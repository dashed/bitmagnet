package metainforequester

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/peer_protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
)

type Requester interface {
	Request(context.Context, protocol.ID, netip.AddrPort) (Response, error)
}

type requester struct {
	clientID protocol.ID
	timeout  time.Duration
	dialer   *net.Dialer
	budget   *untrusted.Budget
	// pass is asked about each address before a connection is opened. Only a test has another than outbound.Door.
	pass func(netip.AddrPort) (netip.AddrPort, error)
}

type ExtensionBit uint

// https://www.bittorrent.org/beps/bep_0004.html
// https://wiki.theory.org/BitTorrentSpecification.html#Reserved_Bytes
const (
	// ExtensionBitDht http://www.bittorrent.org/beps/bep_0005.html
	ExtensionBitDht = 0
	// ExtensionBitFast http://www.bittorrent.org/beps/bep_0006.html
	ExtensionBitFast = 2
	// ExtensionBitV2 "Hybrid torrent legacy to v2 upgrade"
	ExtensionBitV2                           = 7
	ExtensionBitAzureusExtensionNegotiation1 = 16
	ExtensionBitAzureusExtensionNegotiation2 = 17
	// ExtensionBitLtep LibTorrent Extension Protocol, http://www.bittorrent.org/beps/bep_0010.html
	ExtensionBitLtep = 20
	// ExtensionBitLocationAwareProtocol https://wiki.theory.org/BitTorrent_Location-aware_Protocol_1
	ExtensionBitLocationAwareProtocol = 43
	// ExtensionBitAzureusMessagingProtocol https://www.bittorrent.org/beps/bep_0004.html
	ExtensionBitAzureusMessagingProtocol = 63
)

type PeerExtensionBits [8]byte

func NewPeerExtensionBits(bits ...ExtensionBit) (ret PeerExtensionBits) {
	for _, b := range bits {
		ret = ret.WithBit(b, true)
	}

	return
}

func (pex PeerExtensionBits) WithBit(bit ExtensionBit, on bool) PeerExtensionBits {
	if on {
		pex[7-bit/8] |= 1 << (bit % 8)
	} else {
		pex[7-bit/8] &^= 1 << (bit % 8)
	}

	return pex
}

func (pex PeerExtensionBits) GetBit(bit ExtensionBit) bool {
	return pex[7-bit/8]&(1<<(bit%8)) != 0
}

type HandshakeInfo struct {
	PeerID            protocol.ID
	PeerExtensionBits PeerExtensionBits
}

type Response struct {
	HandshakeInfo
	metainfo.ParsedInfo
	// Held is the part of the memory for what peers send that this response has. Whoever is done with the
	// response releases it.
	Held *untrusted.Share
}

func (r requester) Request(
	ctx context.Context,
	infoHash protocol.ID,
	addr netip.AddrPort,
) (res Response, err error) {
	defer untrusted.Recover(&err)

	timeoutCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	conn, connErr := r.connect(timeoutCtx, addr)
	if connErr != nil {
		return Response{}, connErr
	}

	defer func() {
		_ = conn.Close()
	}()

	hsInfo, btHandshakeErr := btHandshake(conn, infoHash, r.clientID)
	if btHandshakeErr != nil {
		return Response{}, btHandshakeErr
	}

	metadataSize, utMetadata, exHandshakeErr := exHandshake(conn)
	if exHandshakeErr != nil {
		return Response{}, exHandshakeErr
	}

	if requestAllPiecesErr := requestAllPieces(conn, metadataSize, utMetadata); requestAllPiecesErr != nil {
		return Response{}, requestAllPiecesErr
	}

	share := r.budget.Share()

	// This is true once the response has the share. It isn't after a panic either.
	handedOver := false

	defer func() {
		if !handedOver {
			share.Release()
		}
	}()

	pieces, readAllPiecesErr := readAllPieces(timeoutCtx, conn, metadataSize, share)
	if readAllPiecesErr != nil {
		return Response{}, readAllPiecesErr
	}

	parsed, parseErr := metainfo.ParseMetaInfoWithin(infoHash, pieces, func(size int) error {
		return share.Resize(timeoutCtx, size)
	})
	if parseErr != nil {
		return Response{}, parseErr
	}

	handedOver = true

	return Response{
		HandshakeInfo: hsInfo,
		ParsedInfo:    parsed,
		Held:          share,
	}, nil
}

func (r requester) connect(ctx context.Context, addr netip.AddrPort) (conn *net.TCPConn, err error) {
	addr, err = r.pass(addr)
	if err != nil {
		return
	}

	c, dialErr := r.dialer.DialContext(ctx, "tcp4", addr.String())
	if dialErr != nil {
		err = dialErr
		return
	}

	tcpConn := c.(*net.TCPConn)
	closeConn := func() {
		_ = tcpConn.Close()
	}
	// If sec == 0, operating system discards any unsent or unacknowledged data [after Close() has been called].
	if setLingerErr := tcpConn.SetLinger(0); setLingerErr != nil {
		err = setLingerErr

		closeConn()

		return
	}

	deadline, ok := ctx.Deadline()
	if ok {
		if setDeadlineErr := tcpConn.SetDeadline(deadline); setDeadlineErr != nil {
			err = setDeadlineErr

			closeConn()

			return
		}
	}

	return tcpConn, nil
}

var myExBits = NewPeerExtensionBits(ExtensionBitDht, ExtensionBitLtep)

func btHandshake(rw io.ReadWriter, infoHash protocol.ID, clientID protocol.ID) (HandshakeInfo, error) {
	handshakeBytes := make([]byte, 0, 68)
	handshakeBytes = append(handshakeBytes, peer_protocol.Protocol...)
	handshakeBytes = append(handshakeBytes, myExBits[:]...)
	handshakeBytes = append(handshakeBytes, infoHash[:]...)
	handshakeBytes = append(handshakeBytes, clientID[:]...)

	if n, hsErr := rw.Write(handshakeBytes); hsErr != nil {
		return HandshakeInfo{}, hsErr
	} else if n != 68 {
		panic("handshake bytes must have length 68")
	}

	handshakeResponse := make([]byte, 68)
	if n, hsErr := io.ReadFull(rw, handshakeResponse); hsErr != nil {
		return HandshakeInfo{},
			fmt.Errorf("failed to read all handshake bytes (%d): %w / %s", n, hsErr, infoHash.String())
	}

	if !bytes.HasPrefix(handshakeResponse, []byte(peer_protocol.Protocol)) {
		return HandshakeInfo{}, errors.New("invalid handshake response received")
	}

	var peerExBits PeerExtensionBits

	copy(peerExBits[:], handshakeResponse[20:28])

	if !peerExBits.GetBit(ExtensionBitLtep) {
		return HandshakeInfo{}, errors.New("peer does not support the extension protocol")
	}

	var resHash protocol.ID

	copy(resHash[:], handshakeResponse[28:48])

	if resHash != infoHash {
		return HandshakeInfo{}, errors.New("infohash mismatch")
	}

	var resPeerID protocol.ID

	copy(resPeerID[:], handshakeResponse[48:68])

	return HandshakeInfo{
		PeerID:            resPeerID,
		PeerExtensionBits: peerExBits,
	}, nil
}

type extDict struct {
	MsgType int `bencode:"msg_type"`
	Piece   int `bencode:"piece"`
}

const (
	maxMetadataSize = 10 * 1024 * 1024
	// maxExMessageSize is how long an extension message may be. That of a piece has 16 KiB and a header.
	maxExMessageSize = 64 * 1024
	pieceSize        = 16 * 1024
)

func exHandshake(rw io.ReadWriter) (metadataSize uint, utMetadata uint8, err error) {
	if _, writeErr := rw.Write([]byte("\x00\x00\x00\x1a\x14\x00d1:md11:ut_metadatai1eee")); err != nil {
		err = writeErr
		return
	}

	rExMessage, readErr := readExMessage(rw)
	if readErr != nil {
		err = readErr
		return
	}
	// Extension Handshake has the Extension Message id = 0x00
	if rExMessage[1] != 0 {
		err = errors.New("first extension message is not an extension handshake")
		return
	}

	handshake, _, checkErr := untrusted.Check(rExMessage[2:])
	if checkErr != nil {
		err = checkErr
		return
	}

	size, id := 0, 0

	if pairsErr := handshake.Pairs(func(key []byte, value untrusted.Value) error {
		switch string(key) {
		case "metadata_size":
			return value.Unmarshal(&size)
		case "m":
			return value.Pairs(func(key []byte, value untrusted.Value) error {
				if string(key) != "ut_metadata" {
					return nil
				}

				return value.Unmarshal(&id)
			})
		default:
			return nil
		}
	}); pairsErr != nil {
		err = pairsErr
		return
	}

	if 0 >= size || size >= maxMetadataSize {
		err = errors.New("metadata too big or its size is less than or equal zero")
		return
	}

	if 0 >= id || id >= 255 {
		err = errors.New("ut_metadata is not an uint8")
		return
	}

	return uint(size), uint8(id), nil
}

func requestAllPieces(w io.Writer, metadataSize uint, utMetadata uint8) error {
	nPieces := int(math.Ceil(float64(metadataSize) / math.Pow(2, 14)))
	for piece := range nPieces {
		extDictDump, err := bencode.Marshal(extDict{
			MsgType: 0,
			Piece:   piece,
		})
		if err != nil { // ASSERT
			panic(err)
		}

		if _, writeErr := fmt.Fprintf(w,
			"%s\x14%s%s",
			uintToBigEndian4(uint(2+len(extDictDump))),
			[]byte{utMetadata},
			extDictDump); writeErr != nil {
			return writeErr
		}
	}

	return nil
}

func uintToBigEndian4(i uint) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(i))

	return b
}

// readAllPieces returns the metadata. It takes room in the share for each piece before it reads the next
// one, and none for the size that the peer claims.
func readAllPieces(
	ctx context.Context,
	r io.Reader,
	metadataSize uint,
	share *untrusted.Share,
) ([]byte, error) {
	type part struct {
		offset int
		bytes  []byte
	}

	var parts []part

	size, received := int(metadataSize), 0

	for received < size {
		message, err := readUmMessage(r)
		if err != nil {
			return nil, err
		}

		header, metadataPiece, err := splitUmMessage(message[2:])
		if err != nil {
			return nil, err
		}

		if header.MsgType == 2 { // reject
			return nil, errors.New("remote peer rejected sending metadataBytes")
		}

		if header.MsgType != 1 { // data
			continue
		}

		// BEP 9 explicitly states:
		//   > If the piece is the last piece of the metadata, it may be less than 16kiB. If
		//   > it is not the last piece of the metadata, it MUST be 16kiB.
		//
		// Hence...
		//   ... if the length of metadataPiece is more than 16kiB, we err.
		if len(metadataPiece) > pieceSize {
			return nil, errors.New("metadataPiece > 16kiB")
		}

		received += len(metadataPiece)
		// ... if the length of @metadataPiece is less than 16kiB AND the metadata is NOT
		// complete then we err.
		if len(metadataPiece) < pieceSize && received != size {
			return nil, errors.New("metadataPiece < 16 kiB but incomplete")
		}

		if received > size {
			return nil, errors.New("receivedSize > metadataSize")
		}

		// The number is compared before it is multiplied: a large one would overflow.
		piece := header.Piece
		if piece < 0 || piece > size/pieceSize || piece*pieceSize+len(metadataPiece) > size {
			return nil, errors.New("metadataPiece is outside of the metadata")
		}

		// Twice, because the parts are put together in the end.
		if err := share.Resize(ctx, 2*received); err != nil {
			return nil, err
		}

		parts = append(parts, part{offset: piece * pieceSize, bytes: bytes.Clone(metadataPiece)})
	}

	metadata := make([]byte, size)
	for _, p := range parts {
		copy(metadata[p.offset:], p.bytes)
	}

	return metadata, nil
}

// splitUmMessage returns the header of an ut_metadata message, and what follows it.
func splitUmMessage(message []byte) (header extDict, payload []byte, err error) {
	dict, payload, err := untrusted.Check(message)
	if err != nil {
		return extDict{}, nil, err
	}

	err = dict.Pairs(func(key []byte, value untrusted.Value) error {
		switch string(key) {
		case "msg_type":
			return value.Unmarshal(&header.MsgType)
		case "piece":
			return value.Unmarshal(&header.Piece)
		default:
			return nil
		}
	})
	if err != nil {
		return extDict{}, nil, err
	}

	return header, payload, nil
}

// readExMessage returns the next extension message, sans the first 4 bytes indicating its length. All
// other messages are passed over, and none of them is kept.
func readExMessage(r io.Reader) ([]byte, error) {
	for {
		var lengthBytes [4]byte
		if _, err := io.ReadFull(r, lengthBytes[:]); err != nil {
			return nil, err
		}

		length := int64(binary.BigEndian.Uint32(lengthBytes[:]))
		if length > maxMetadataSize {
			return nil, errors.New("message is longer than max allowed metadata size")
		}

		var message bytes.Buffer

		// Every extension message has at least 2 bytes, and the first is always 20.
		if length >= 2 {
			if err := copyAll(&message, r, 2); err != nil {
				return nil, err
			}

			length -= 2

			if message.Bytes()[0] == byte(peer_protocol.Extended) {
				if length > maxExMessageSize {
					return nil, errors.New("extension message is too long")
				}

				// The buffer grows with what arrives, and not to the length that the peer claims.
				if err := copyAll(&message, r, length); err != nil {
					return nil, err
				}

				return message.Bytes(), nil
			}
		}

		if err := copyAll(io.Discard, r, length); err != nil {
			return nil, err
		}
	}
}

func copyAll(w io.Writer, r io.Reader, length int64) error {
	_, err := io.CopyN(w, r, length)
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}

	return err
}

// readUmMessage returns an ut_metadata extension message, sans the first 4 bytes indicating its
// length.
//
// It will IGNORE all non-"ut_metadata extension" messages!
func readUmMessage(r io.Reader) ([]byte, error) {
	for {
		rExMessage, err := readExMessage(r)
		if err != nil {
			return nil, err
		}

		if rExMessage[1] == 0x01 {
			return rExMessage, nil
		}
	}
}
