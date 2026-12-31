//! BitTorrent Message Stream Encryption / Protocol Encryption (MSE/PE) initiator.
//!
//! Used for peers that reject plaintext BitTorrent handshakes and only accept
//! connections starting with an MSE/PE handshake. This provides protocol
//! obfuscation only: the shared key (`SKEY`) is the public info hash.

use std::cmp::Ordering;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use sha1::{Digest as _, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};

/// Plaintext payload after MSE header obfuscation.
pub(crate) const CRYPTO_PLAINTEXT: u32 = 0x0000_0001;
/// Full RC4 payload stream after MSE header obfuscation.
pub(crate) const CRYPTO_RC4: u32 = 0x0000_0002;
/// Advertise both plaintext and RC4 so the peer can choose either.
const ALL_SUPPORTED_CRYPTO: u32 = CRYPTO_PLAINTEXT | CRYPTO_RC4;

const DH_BYTES: usize = 96;
const DH_PRIV_BYTES: usize = 20;
const MAX_PAD_LEN: usize = 512;
const VC_LEN: usize = 8;
const VC: [u8; VC_LEN] = [0; VC_LEN];
/// Maximum bytes scanned after reading `Yb` (96B) to locate `ENCRYPT_B(VC)` (8B):
/// up to 512 bytes of `PadB` plus the 8-byte verification constant (616 bytes total
/// from the start of the stream).
const MAX_VC_SCAN: usize = MAX_PAD_LEN + VC_LEN;
const RC4_DISCARD_BYTES: usize = 1024;
/// Bounded per-chunk write buffer size for RC4 stream encryption.
const RC4_CHUNK_SIZE: usize = 4096;
/// Stack buffer size when draining `PadD` without retaining it in memory.
const PAD_D_DISCARD_CHUNK: usize = 1024;

/// Failure during the MSE/PE initiator handshake.
#[derive(Debug, thiserror::Error)]
pub(crate) enum MseError {
    #[error("MSE I/O error: {0}")]
    Io(#[source] io::Error),
    #[error("failed to synchronize on MSE verification constant")]
    VcSyncFailed,
    #[error("peer selected unsupported MSE crypto method 0x{0:08x}")]
    UnsupportedCryptoMethod(u32),
    #[error("OS entropy unavailable for MSE handshake: {0}")]
    Entropy(getrandom::Error),
    #[error("MSE initial payload length {0} exceeds u16::MAX")]
    InitialPayloadTooLarge(usize),
}

/// Stream returned by [`initiate`] once both sides agree on plaintext or RC4.
pub(crate) enum MseStream<S> {
    Plain(S),
    Rc4(Box<Rc4Stream<S>>),
}

impl<S: AsyncRead + Unpin> AsyncRead for MseStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(inner) => Pin::new(inner).poll_read(cx, buf),
            Self::Rc4(inner) => Pin::new(&mut **inner).poll_read(cx, buf),
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for MseStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(inner) => Pin::new(inner).poll_write(cx, buf),
            Self::Rc4(inner) => Pin::new(&mut **inner).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(inner) => Pin::new(inner).poll_flush(cx),
            Self::Rc4(inner) => Pin::new(&mut **inner).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(inner) => Pin::new(inner).poll_shutdown(cx),
            Self::Rc4(inner) => Pin::new(&mut **inner).poll_shutdown(cx),
        }
    }
}

/// Bounded-chunk RC4 wrapper around an async stream.
///
/// Incoming bytes are decrypted in place directly in the caller's `ReadBuf`.
/// Outgoing bytes are encrypted into a fixed 4 KiB heap buffer and drained to
/// the underlying writer before returning `Poll::Ready`, preserving cipher
/// stream alignment across partial writes and `Poll::Pending`.
pub(crate) struct Rc4Stream<S> {
    inner: S,
    enc: Rc4,
    dec: Rc4,
    write_buf: Box<[u8; RC4_CHUNK_SIZE]>,
    write_pos: usize,
    write_len: usize,
}

impl<S> Rc4Stream<S> {
    fn new(inner: S, enc: Rc4, dec: Rc4) -> Self {
        Self {
            inner,
            enc,
            dec,
            write_buf: Box::new([0_u8; RC4_CHUNK_SIZE]),
            write_pos: 0,
            write_len: 0,
        }
    }
}

impl<S: AsyncWrite + Unpin> Rc4Stream<S> {
    fn poll_drain_write_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.write_pos < self.write_len {
            match Pin::new(&mut self.inner)
                .poll_write(cx, &self.write_buf[self.write_pos..self.write_len])
            {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => {
                    self.write_pos = 0;
                    self.write_len = 0;
                    return Poll::Ready(Err(err));
                }
                Poll::Ready(Ok(0)) => {
                    self.write_pos = 0;
                    self.write_len = 0;
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write encrypted MSE bytes",
                    )));
                }
                Poll::Ready(Ok(written)) => {
                    self.write_pos += written;
                }
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Rc4Stream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let ready = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &ready {
            this.dec.apply_keystream(&mut buf.filled_mut()[before..]);
        }
        ready
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Rc4Stream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() && this.write_len == 0 {
            return Poll::Ready(Ok(0));
        }
        if this.write_len == 0 {
            let chunk = buf.len().min(RC4_CHUNK_SIZE);
            this.write_buf[..chunk].copy_from_slice(&buf[..chunk]);
            this.enc.apply_keystream(&mut this.write_buf[..chunk]);
            this.write_pos = 0;
            this.write_len = chunk;
        }
        match this.poll_drain_write_buf(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {
                let done = this.write_len.min(buf.len());
                this.write_pos = 0;
                this.write_len = 0;
                Poll::Ready(Ok(done))
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write_buf(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {
                this.write_pos = 0;
                this.write_len = 0;
            }
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.poll_drain_write_buf(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {
                this.write_pos = 0;
                this.write_len = 0;
            }
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

/// Perform the MSE/PE initiator handshake over `stream`, carrying `initial_payload`
/// (the 68-byte BitTorrent handshake) as `IA`.
pub(crate) async fn initiate<S>(
    mut stream: S,
    info_hash: [u8; 20],
    initial_payload: &[u8],
) -> Result<MseStream<S>, MseError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let ia_len = u16::try_from(initial_payload.len())
        .map_err(|_| MseError::InitialPayloadTooLarge(initial_payload.len()))?;

    // Step 1: A -> B: Ya (96 bytes) || PadA (0..=512 random bytes).
    let mut xa = [0_u8; DH_PRIV_BYTES];
    getrandom::fill(&mut xa).map_err(MseError::Entropy)?;
    let ya = U768::pow_mod_p(&U768::TWO, &xa).to_be_bytes();

    let pad_a_len = random_pad_len()?;
    let mut step1 = vec![0_u8; DH_BYTES + pad_a_len];
    step1[..DH_BYTES].copy_from_slice(&ya);
    getrandom::fill(&mut step1[DH_BYTES..]).map_err(MseError::Entropy)?;
    stream.write_all(&step1).await.map_err(MseError::Io)?;
    stream.flush().await.map_err(MseError::Io)?;

    // Step 2: B -> A: Yb (96 bytes).
    let mut yb_bytes = [0_u8; DH_BYTES];
    stream
        .read_exact(&mut yb_bytes)
        .await
        .map_err(MseError::Io)?;
    let shared_secret = U768::pow_mod_p(&U768::from_be_bytes(&yb_bytes), &xa).to_be_bytes();

    let mut enc = Rc4::new(&sha1_parts(&[b"keyA", &shared_secret, &info_hash]));
    let mut dec = Rc4::new(&sha1_parts(&[b"keyB", &shared_secret, &info_hash]));

    // Step 3: A -> B:
    //   HASH('req1'||S) || (HASH('req2'||SKEY) ^ HASH('req3'||S))
    //   || ENCRYPT_A(VC || crypto_provide || len(PadC) || PadC || len(IA) || IA)
    let req1 = sha1_parts(&[b"req1", &shared_secret]);
    let req2 = sha1_parts(&[b"req2", &info_hash]);
    let req3 = sha1_parts(&[b"req3", &shared_secret]);
    let req2_xor_req3: [u8; 20] = std::array::from_fn(|i| req2[i] ^ req3[i]);

    let pad_c_len = random_pad_len()?;
    let encrypted_len = VC_LEN + 4 + 2 + pad_c_len + 2 + initial_payload.len();
    let mut step3 = Vec::with_capacity(40 + encrypted_len);
    step3.extend_from_slice(&req1);
    step3.extend_from_slice(&req2_xor_req3);
    let enc_start = step3.len();
    step3.extend_from_slice(&VC);
    step3.extend_from_slice(&ALL_SUPPORTED_CRYPTO.to_be_bytes());
    step3.extend_from_slice(&(pad_c_len as u16).to_be_bytes());
    step3.resize(step3.len() + pad_c_len, 0);
    step3.extend_from_slice(&ia_len.to_be_bytes());
    step3.extend_from_slice(initial_payload);
    enc.apply_keystream(&mut step3[enc_start..]);

    stream.write_all(&step3).await.map_err(MseError::Io)?;
    stream.flush().await.map_err(MseError::Io)?;

    // Step 4: B -> A: PadB (0..=512B) || ENCRYPT_B(VC || crypto_select || len(PadD) || PadD).
    let mut expected_evc = VC;
    dec.apply_keystream(&mut expected_evc);
    read_until_evc(&mut stream, &expected_evc).await?;

    let mut header = [0_u8; 6];
    stream.read_exact(&mut header).await.map_err(MseError::Io)?;
    dec.apply_keystream(&mut header);

    let crypto_select = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let pad_d_len = usize::from(u16::from_be_bytes([header[4], header[5]]));

    if crypto_select != CRYPTO_PLAINTEXT && crypto_select != CRYPTO_RC4 {
        return Err(MseError::UnsupportedCryptoMethod(crypto_select));
    }

    // Drain PadD in bounded chunks without retaining it in memory.
    let mut discard = [0_u8; PAD_D_DISCARD_CHUNK];
    let mut remaining = pad_d_len;
    while remaining > 0 {
        let chunk = remaining.min(discard.len());
        stream
            .read_exact(&mut discard[..chunk])
            .await
            .map_err(MseError::Io)?;
        if crypto_select == CRYPTO_RC4 {
            dec.apply_keystream(&mut discard[..chunk]);
        }
        remaining -= chunk;
    }

    if crypto_select == CRYPTO_RC4 {
        Ok(MseStream::Rc4(Box::new(Rc4Stream::new(stream, enc, dec))))
    } else {
        Ok(MseStream::Plain(stream))
    }
}

/// Read up to `MAX_VC_SCAN` (520) bytes from `stream` until `expected_evc` matches
/// at the end of the sliding window, without reading a single byte past it.
async fn read_until_evc<S>(stream: &mut S, expected_evc: &[u8; VC_LEN]) -> Result<(), MseError>
where
    S: AsyncRead + Unpin,
{
    let mut window = [0_u8; VC_LEN];
    let mut matched = 0_usize;
    let mut total_read = 0_usize;

    loop {
        let need = VC_LEN - matched;
        if total_read + need > MAX_VC_SCAN {
            return Err(MseError::VcSyncFailed);
        }
        stream
            .read_exact(&mut window[matched..])
            .await
            .map_err(MseError::Io)?;
        total_read += need;

        matched = suffix_prefix_match(&window, expected_evc);
        if matched == VC_LEN {
            return Ok(());
        }
        if matched > 0 {
            window.copy_within(VC_LEN - matched.., 0);
        }
    }
}

fn suffix_prefix_match(window: &[u8; VC_LEN], target: &[u8; VC_LEN]) -> usize {
    for len in (1..=VC_LEN).rev() {
        if window[VC_LEN - len..] == target[..len] {
            return len;
        }
    }
    0
}

fn sha1_parts(parts: &[&[u8]]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// Uniform random padding length in `0..=512`.
fn random_pad_len() -> Result<usize, MseError> {
    const RANGE: u16 = (MAX_PAD_LEN + 1) as u16;
    const LIMIT: u16 = (u16::MAX / RANGE) * RANGE;
    let mut raw = [0_u8; 2];
    loop {
        getrandom::fill(&mut raw).map_err(MseError::Entropy)?;
        let value = u16::from_be_bytes(raw);
        if value < LIMIT {
            return Ok(usize::from(value % RANGE));
        }
    }
}

/// Pure-Rust RC4 stream cipher with MSE's initial 1024-byte keystream discard.
struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    fn new(key: &[u8]) -> Self {
        let mut rc4 = Self::raw(key);
        rc4.discard(RC4_DISCARD_BYTES);
        rc4
    }

    fn raw(key: &[u8]) -> Self {
        let mut s = [0_u8; 256];
        for (idx, slot) in s.iter_mut().enumerate() {
            *slot = idx as u8;
        }
        let mut j: u8 = 0;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, usize::from(j));
        }
        Self { s, i: 0, j: 0 }
    }

    fn discard(&mut self, count: usize) {
        for _ in 0..count {
            let _ = self.next_byte();
        }
    }

    fn next_byte(&mut self) -> u8 {
        self.i = self.i.wrapping_add(1);
        self.j = self.j.wrapping_add(self.s[usize::from(self.i)]);
        self.s.swap(usize::from(self.i), usize::from(self.j));
        let idx = self.s[usize::from(self.i)].wrapping_add(self.s[usize::from(self.j)]);
        self.s[usize::from(idx)]
    }

    fn apply_keystream(&mut self, data: &mut [u8]) {
        for byte in data {
            *byte ^= self.next_byte();
        }
    }
}

/// Fixed-width 768-bit unsigned integer (little-endian 64-bit limbs) for MSE Diffie-Hellman.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct U768([u64; 12]);

/// Standard 768-bit MSE prime P:
/// `0xFFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74`
/// `020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F1437`
/// `4FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563`
const P: U768 = U768([
    0x0000_0000_0009_0563,
    0xf44c_42e9_a63a_3621,
    0xe485_b576_625e_7ec6,
    0x4fe1_356d_6d51_c245,
    0x302b_0a6d_f25f_1437,
    0xef95_19b3_cd3a_431b,
    0x514a_0879_8e34_04dd,
    0x020b_bea6_3b13_9b22,
    0x2902_4e08_8a67_cc74,
    0xc4c6_628b_80dc_1cd1,
    0xc90f_daa2_2168_c234,
    0xffff_ffff_ffff_ffff,
]);

/// `-P^{-1} mod 2^64` for Montgomery reduction (`P.0[0] * P_INV == -1 mod 2^64`).
const P_INV: u64 = 0x6d5d_6e69_9507_5bb5;

/// `R mod P`, where `R = 2^768`.
const R_MOD_P: U768 = U768([
    0xffff_ffff_fff6_fa9d,
    0x0bb3_bd16_59c5_c9de,
    0x1b7a_4a89_9da1_8139,
    0xb01e_ca92_92ae_3dba,
    0xcfd4_f592_0da0_ebc8,
    0x106a_e64c_32c5_bce4,
    0xaeb5_f786_71cb_fb22,
    0xfdf4_4159_c4ec_64dd,
    0xd6fd_b1f7_7598_338b,
    0x3b39_9d74_7f23_e32e,
    0x36f0_255d_de97_3dcb,
    0x0000_0000_0000_0000,
]);

/// `R^2 mod P`, where `R = 2^768`.
const R2_MOD_P: U768 = U768([
    0x95f0_1940_4628_1a8e,
    0xff0c_a2a3_d838_c985,
    0x6d9f_1759_93af_6d83,
    0xd4c8_5168_a99a_751f,
    0x3423_ecee_2ddc_6158,
    0xd515_b23c_d4ac_e6dd,
    0x112c_e562_82e5_1749,
    0x3361_bff3_3a35_e04b,
    0xafbc_0835_54e8_5ee3,
    0xa95d_0ecb_c567_9266,
    0x8d00_1cb9_8c6f_28c7,
    0xa613_0c9d_54da_3d53,
]);

impl Ord for U768 {
    fn cmp(&self, other: &Self) -> Ordering {
        for (&lhs, &rhs) in self.0.iter().zip(&other.0).rev() {
            match lhs.cmp(&rhs) {
                Ordering::Equal => continue,
                ord => return ord,
            }
        }
        Ordering::Equal
    }
}

impl PartialOrd for U768 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl U768 {
    const ONE: Self = Self([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    const TWO: Self = Self([2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

    fn from_be_bytes(bytes: &[u8; DH_BYTES]) -> Self {
        let mut limbs = [0_u64; 12];
        for (i, limb) in limbs.iter_mut().enumerate() {
            let offset = (11 - i) * 8;
            *limb = u64::from_be_bytes(bytes[offset..offset + 8].try_into().expect("8-byte chunk"));
        }
        Self(limbs)
    }

    fn to_be_bytes(self) -> [u8; DH_BYTES] {
        let mut bytes = [0_u8; DH_BYTES];
        for (i, &limb) in self.0.iter().enumerate() {
            let offset = (11 - i) * 8;
            bytes[offset..offset + 8].copy_from_slice(&limb.to_be_bytes());
        }
        bytes
    }

    fn sub_assign_wrapping(&mut self, rhs: &Self) {
        let mut borrow = false;
        for (lhs, &rhs_limb) in self.0.iter_mut().zip(&rhs.0) {
            let (diff, b1) = lhs.overflowing_sub(rhs_limb);
            let (diff, b2) = diff.overflowing_sub(u64::from(borrow));
            *lhs = diff;
            borrow = b1 || b2;
        }
    }

    /// Montgomery CIOS multiplication: `(a * b * R^{-1}) mod P` for `a, b < P`.
    fn mont_mul(a: &Self, b: &Self) -> Self {
        let mut t = [0_u64; 14];
        for &bi in &b.0 {
            let mut carry: u128 = 0;
            for (slot, &aj) in t.iter_mut().zip(&a.0) {
                let prod = u128::from(aj) * u128::from(bi) + u128::from(*slot) + carry;
                *slot = prod as u64;
                carry = prod >> 64;
            }
            let sum = u128::from(t[12]) + carry;
            t[12] = sum as u64;
            t[13] = (sum >> 64) as u64;

            let m = t[0].wrapping_mul(P_INV);
            let mut carry = (u128::from(t[0]) + u128::from(m) * u128::from(P.0[0])) >> 64;
            for j in 1..12 {
                let prod = u128::from(t[j]) + u128::from(m) * u128::from(P.0[j]) + carry;
                t[j - 1] = prod as u64;
                carry = prod >> 64;
            }
            let sum = u128::from(t[12]) + carry;
            t[11] = sum as u64;
            t[12] = t[13] + (sum >> 64) as u64;
            t[13] = 0;
        }

        let mut res = Self(t[..12].try_into().expect("12 limbs"));
        if t[12] != 0 || res >= P {
            res.sub_assign_wrapping(&P);
        }
        res
    }

    /// Computes `base^exp mod P`, where `exp` is a big-endian unsigned integer.
    fn pow_mod_p(base: &Self, exp_be: &[u8]) -> Self {
        let mut base = *base;
        // Since P > 2^767, at most one subtraction reduces any 768-bit input into 0..P.
        if base >= P {
            base.sub_assign_wrapping(&P);
        }
        let base_m = Self::mont_mul(&base, &R2_MOD_P);
        let mut acc = R_MOD_P;
        for &byte in exp_be {
            for bit in (0..8).rev() {
                acc = Self::mont_mul(&acc, &acc);
                if (byte >> bit) & 1 == 1 {
                    acc = Self::mont_mul(&acc, &base_m);
                }
            }
        }
        Self::mont_mul(&acc, &Self::ONE)
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// Test MSE/PE responder implementing the peer side of the handshake.
    pub(crate) async fn accept<S>(
        mut stream: S,
        info_hash: [u8; 20],
        crypto_select: u32,
        pad_b_len: usize,
        pad_d_len: usize,
    ) -> Result<(MseStream<S>, Vec<u8>), MseError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        // Step 1: read initiator's Ya (96 bytes).
        let mut ya_bytes = [0_u8; DH_BYTES];
        stream
            .read_exact(&mut ya_bytes)
            .await
            .map_err(MseError::Io)?;

        // Step 2: send Yb (96 bytes) || PadB.
        let mut xb = [0_u8; DH_PRIV_BYTES];
        getrandom::fill(&mut xb).map_err(MseError::Entropy)?;
        let yb = U768::pow_mod_p(&U768::TWO, &xb).to_be_bytes();
        let mut step2 = vec![0_u8; DH_BYTES + pad_b_len];
        step2[..DH_BYTES].copy_from_slice(&yb);
        getrandom::fill(&mut step2[DH_BYTES..]).map_err(MseError::Entropy)?;
        stream.write_all(&step2).await.map_err(MseError::Io)?;
        stream.flush().await.map_err(MseError::Io)?;

        let shared_secret = U768::pow_mod_p(&U768::from_be_bytes(&ya_bytes), &xb).to_be_bytes();

        // Step 3: synchronize on HASH('req1' || S) after up to 512 bytes of PadA.
        let req1 = sha1_parts(&[b"req1", &shared_secret]);
        read_until_bytes(&mut stream, &req1, MAX_PAD_LEN + req1.len()).await?;

        let mut xored = [0_u8; 20];
        stream.read_exact(&mut xored).await.map_err(MseError::Io)?;
        let req2 = sha1_parts(&[b"req2", &info_hash]);
        let req3 = sha1_parts(&[b"req3", &shared_secret]);
        for (&got, (&r2, &r3)) in xored.iter().zip(req2.iter().zip(&req3)) {
            assert_eq!(got, r2 ^ r3, "info_hash mismatch in MSE step 3");
        }

        let mut dec = Rc4::new(&sha1_parts(&[b"keyA", &shared_secret, &info_hash]));
        let mut enc = Rc4::new(&sha1_parts(&[b"keyB", &shared_secret, &info_hash]));

        let mut header = [0_u8; 14];
        stream.read_exact(&mut header).await.map_err(MseError::Io)?;
        dec.apply_keystream(&mut header);
        assert_eq!(&header[0..8], &VC, "initiator VC must be zero");
        let crypto_provide = u32::from_be_bytes(header[8..12].try_into().unwrap());
        assert_eq!(crypto_provide, ALL_SUPPORTED_CRYPTO);
        let pad_c_len = usize::from(u16::from_be_bytes([header[12], header[13]]));

        let mut pad_c = vec![0_u8; pad_c_len];
        stream.read_exact(&mut pad_c).await.map_err(MseError::Io)?;
        dec.apply_keystream(&mut pad_c);

        let mut ia_len_bytes = [0_u8; 2];
        stream
            .read_exact(&mut ia_len_bytes)
            .await
            .map_err(MseError::Io)?;
        dec.apply_keystream(&mut ia_len_bytes);
        let ia_len = usize::from(u16::from_be_bytes(ia_len_bytes));

        let mut ia = vec![0_u8; ia_len];
        stream.read_exact(&mut ia).await.map_err(MseError::Io)?;
        dec.apply_keystream(&mut ia);

        // Step 4: send ENCRYPT_B(VC || crypto_select || len(PadD) || PadD).
        let mut step4 = Vec::with_capacity(VC_LEN + 4 + 2 + pad_d_len);
        step4.extend_from_slice(&VC);
        step4.extend_from_slice(&crypto_select.to_be_bytes());
        step4.extend_from_slice(&(pad_d_len as u16).to_be_bytes());
        step4.resize(step4.len() + pad_d_len, 0);
        enc.apply_keystream(&mut step4);
        stream.write_all(&step4).await.map_err(MseError::Io)?;
        stream.flush().await.map_err(MseError::Io)?;

        let wrapped = if crypto_select == CRYPTO_RC4 {
            MseStream::Rc4(Box::new(Rc4Stream::new(stream, enc, dec)))
        } else {
            MseStream::Plain(stream)
        };
        Ok((wrapped, ia))
    }

    async fn read_until_bytes<S>(
        stream: &mut S,
        target: &[u8],
        max_scan: usize,
    ) -> Result<(), MseError>
    where
        S: AsyncRead + Unpin,
    {
        let mut window = vec![0_u8; target.len()];
        let mut matched = 0_usize;
        let mut total_read = 0_usize;

        loop {
            let need = target.len() - matched;
            if total_read + need > max_scan {
                return Err(MseError::VcSyncFailed);
            }
            stream
                .read_exact(&mut window[matched..])
                .await
                .map_err(MseError::Io)?;
            total_read += need;

            matched = 0;
            for len in (1..=target.len()).rev() {
                if window[target.len() - len..] == target[..len] {
                    matched = len;
                    break;
                }
            }
            if matched == target.len() {
                return Ok(());
            }
            if matched > 0 {
                window.copy_within(target.len() - matched.., 0);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::accept;
    use super::*;

    fn hex_to_96(hex: &str) -> [u8; 96] {
        assert_eq!(hex.len(), 192);
        let mut out = [0_u8; 96];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap();
        }
        out
    }

    #[test]
    fn montgomery_constants_and_768bit_dh_match_reference_vectors() {
        assert_eq!(P.0[0].wrapping_mul(P_INV), u64::MAX);
        // R_MOD_P = 2^768 - P, so P + R_MOD_P == 0 mod 2^768.
        let mut carry = false;
        for (&p_limb, &r_limb) in P.0.iter().zip(&R_MOD_P.0) {
            let (s1, c1) = p_limb.overflowing_add(r_limb);
            let (s2, c2) = s1.overflowing_add(u64::from(carry));
            assert_eq!(s2, 0);
            carry = c1 || c2;
        }
        assert!(carry);
        // mont_mul(R_MOD_P, R_MOD_P) == R mod P and mont_mul(1, R2_MOD_P) == R mod P.
        assert_eq!(U768::mont_mul(&U768::ONE, &R2_MOD_P), R_MOD_P);
        assert_eq!(U768::mont_mul(&R_MOD_P, &U768::ONE), U768::ONE);

        // (P - 1)^2 mod P == 1.
        let mut p_minus_1 = P;
        p_minus_1.sub_assign_wrapping(&U768::ONE);
        assert_eq!(U768::pow_mod_p(&p_minus_1, &[2]), U768::ONE);
        // Input >= P reduces mod P cleanly: P^3 mod P == 0, (P + 2)^1 mod P == 2.
        assert_eq!(U768::pow_mod_p(&P, &[3]), U768([0; 12]));

        // Cross-check deterministic DH exchange against Python pow(..., P).
        let xa: [u8; 20] = std::array::from_fn(|i| (i + 1) as u8);
        let xb: [u8; 20] = std::array::from_fn(|i| (i + 21) as u8);
        let ya = U768::pow_mod_p(&U768::TWO, &xa);
        let yb = U768::pow_mod_p(&U768::TWO, &xb);
        let s_a = U768::pow_mod_p(&yb, &xa);
        let s_b = U768::pow_mod_p(&ya, &xb);
        assert_eq!(s_a, s_b);
        assert_eq!(
            ya.to_be_bytes(),
            hex_to_96(
                "96e112dab29e8c5272accb9b17b26887ce54a144a4e3b697c7d159b7a817e556\
                 b0918db2b4c658e02a87f7e5fb14b18a553e084cbf3dad2d30f16596ccb982d4\
                 06258c61b30c5c1dae2ddc60bdbd48d79896312aad63238c39e1a633821eb693"
            )
        );
        assert_eq!(
            yb.to_be_bytes(),
            hex_to_96(
                "a3e981e821087e74b889c5bfc373ec5be9ed09c85282b9cdb6b07dbaabe0ee51\
                 38a91e6245657219d1019ce47ed3613f037c6932a69069a3928b146b354e79cb\
                 feaad601d12598943c43b5b5529915b2c604e43fd6f9ced4efbe68f9edfaeee7"
            )
        );
        assert_eq!(
            s_a.to_be_bytes(),
            hex_to_96(
                "994aac6c359990cf4f678a1742b587eb1a5248ec7fcc0d0bcfcb12d2461bc1fe\
                 25417b70869697d9ca884832f1c5f2a2fd3318c22a5a6ba170d36aac91405457\
                 c1e8137b1534a776865ed353f12422ff6afc58435f8bd443f61dd051a37bcdeb"
            )
        );
    }

    #[test]
    fn rc4_matches_rfc_6229_vector_and_discards_first_1024_bytes() {
        // RFC 6229 Section 2: 40-bit key 0x0102030405.
        let key = [0x01, 0x02, 0x03, 0x04, 0x05];
        let mut raw = Rc4::raw(&key);
        let mut first_16 = [0_u8; 16];
        raw.apply_keystream(&mut first_16);
        assert_eq!(
            first_16,
            [
                0xb2, 0x39, 0x63, 0x05, 0xf0, 0x3d, 0xc0, 0x27, 0xcc, 0xc3, 0x52, 0x4a, 0x0a, 0x11,
                0x18, 0xa8
            ]
        );

        // Advance raw to offset 1024 and compare against Rc4::new (which discards 1024 bytes).
        raw.discard(1024 - 16);
        let mut expected_at_1024 = [0_u8; 16];
        raw.apply_keystream(&mut expected_at_1024);
        assert_eq!(
            expected_at_1024,
            [
                0x30, 0xab, 0xbc, 0xc7, 0xc2, 0x0b, 0x01, 0x60, 0x9f, 0x23, 0xee, 0x2d, 0x5f, 0x6b,
                0xb7, 0xdf
            ]
        );

        let mut mse_rc4 = Rc4::new(&key);
        let mut actual_at_1024 = [0_u8; 16];
        mse_rc4.apply_keystream(&mut actual_at_1024);
        assert_eq!(actual_at_1024, expected_at_1024);
    }

    #[tokio::test]
    async fn initiator_handshakes_with_responder_for_plaintext_and_rc4_across_pad_sizes() {
        let info_hash = [0x42_u8; 20];
        let initial_payload = [0x7a_u8; 68];

        for method in [CRYPTO_PLAINTEXT, CRYPTO_RC4] {
            for (pad_b, pad_d) in [
                (0, 0),
                (17, 33),
                (257, 4097),
                (MAX_PAD_LEN, u16::MAX as usize),
            ] {
                let (client_io, server_io) = tokio::io::duplex(2048);
                let server = tokio::spawn(async move {
                    let (stream, ia) = accept(server_io, info_hash, method, pad_b, pad_d)
                        .await
                        .expect("responder handshake");
                    assert_eq!(ia, initial_payload);

                    // Bidirectional multi-chunk payload exceeding RC4_CHUNK_SIZE (4096).
                    let from_server: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
                    let expected_from_client: Vec<u8> =
                        (0..10_000).map(|i| ((i * 7 + 3) % 251) as u8).collect();
                    let (mut r, mut w) = tokio::io::split(stream);
                    let write_task = tokio::spawn(async move {
                        w.write_all(&from_server).await.unwrap();
                        w.flush().await.unwrap();
                    });
                    let mut got_from_client = vec![0_u8; expected_from_client.len()];
                    r.read_exact(&mut got_from_client).await.unwrap();
                    assert_eq!(got_from_client, expected_from_client);
                    write_task.await.unwrap();
                });

                let client = initiate(client_io, info_hash, &initial_payload)
                    .await
                    .expect("initiator handshake");
                assert_eq!(
                    matches!(client, MseStream::Rc4(_)),
                    method == CRYPTO_RC4,
                    "method={method} pad_b={pad_b} pad_d={pad_d}"
                );

                let to_server: Vec<u8> = (0..10_000).map(|i| ((i * 7 + 3) % 251) as u8).collect();
                let expected_from_server: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
                let (mut r, mut w) = tokio::io::split(client);
                let write_task = tokio::spawn(async move {
                    w.write_all(&to_server).await.unwrap();
                    w.flush().await.unwrap();
                });
                let mut got_from_server = vec![0_u8; expected_from_server.len()];
                r.read_exact(&mut got_from_server).await.unwrap();
                assert_eq!(got_from_server, expected_from_server);
                write_task.await.unwrap();
                server.await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn initiator_rejects_garbage_early_eof_and_unsupported_crypto_methods() {
        let info_hash = [0x11_u8; 20];
        let ia = [0x22_u8; 68];

        // 1a. Peer drops before Ya write -> BrokenPipe.
        let (client_io, server_io) = tokio::io::duplex(2048);
        drop(server_io);
        assert!(matches!(
            initiate(client_io, info_hash, &ia).await,
            Err(MseError::Io(err)) if err.kind() == io::ErrorKind::BrokenPipe
        ));

        // 1b. Peer reads Ya and closes write half before sending Yb -> UnexpectedEof.
        let (client_io, server_io) = tokio::io::duplex(2048);
        tokio::spawn(async move {
            let (mut sr, mut sw) = tokio::io::split(server_io);
            let mut ya = [0_u8; DH_BYTES];
            let _ = sr.read_exact(&mut ya).await;
            let _ = sw.shutdown().await;
            let _ = tokio::io::copy(&mut sr, &mut tokio::io::sink()).await;
        });
        assert!(matches!(
            initiate(client_io, info_hash, &ia).await,
            Err(MseError::Io(err)) if err.kind() == io::ErrorKind::UnexpectedEof
        ));

        // 2. Peer sends 96 + 520 garbage bytes without VC.
        let (client_io, server_io) = tokio::io::duplex(2048);
        tokio::spawn(async move {
            let (mut sr, mut sw) = tokio::io::split(server_io);
            let mut ya = [0_u8; 96];
            let _ = sr.read_exact(&mut ya).await;
            let _ = sw.write_all(&vec![0_u8; DH_BYTES + MAX_VC_SCAN]).await;
            let _ = sw.shutdown().await;
            let _ = tokio::io::copy(&mut sr, &mut tokio::io::sink()).await;
        });
        assert!(matches!(
            initiate(client_io, info_hash, &ia).await,
            Err(MseError::VcSyncFailed)
        ));

        // 3. Peer selects unsupported crypto method (0, 3 = AllSupportedCrypto, 4).
        for bad_method in [0_u32, ALL_SUPPORTED_CRYPTO, 4] {
            let (client_io, server_io) = tokio::io::duplex(2048);
            let server = tokio::spawn(async move {
                let _ = accept(server_io, info_hash, bad_method, 11, 0).await;
            });
            assert!(matches!(
                initiate(client_io, info_hash, &ia).await,
                Err(MseError::UnsupportedCryptoMethod(m)) if m == bad_method
            ));
            server.await.unwrap();
        }
    }

    /// Underlying writer that accepts at most 7 bytes per poll and yields Pending between writes.
    struct TinyPartialWriter {
        written: Vec<u8>,
        pending_next: bool,
    }

    impl AsyncWrite for TinyPartialWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.pending_next {
                self.pending_next = false;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.pending_next = true;
            let take = buf.len().min(7);
            self.written.extend_from_slice(&buf[..take]);
            Poll::Ready(Ok(take))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn rc4_stream_preserves_keystream_across_partial_writes_and_pending() {
        let key = [0x99_u8; 20];
        let payload: Vec<u8> = (0..9_000).map(|i| (i % 253) as u8).collect();
        let writer = TinyPartialWriter {
            written: Vec::new(),
            pending_next: true,
        };
        let mut stream = Rc4Stream::new(writer, Rc4::new(&key), Rc4::new(&key));
        // Note: no explicit flush() call — write_all alone must push all bytes to inner.
        stream.write_all(&payload).await.unwrap();

        let mut decrypted = stream.inner.written;
        Rc4::new(&key).apply_keystream(&mut decrypted);
        assert_eq!(decrypted, payload);
    }
}
