//! A place from which nobody can be reached.
//!
//! The crawlers here are the real programs. Without this, a mistake in a test could let them talk to
//! strangers. So none is started before it is clear that the test runs in a network namespace that
//! has the loopback device and no other, and that has no route to anywhere else.

use std::collections::BTreeMap;
use std::fs::read_to_string;
use std::io::ErrorKind;
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::process::Command;

/// Public addresses, and private ones. A socket that is only connected sends nothing with UDP, so
/// this harms nobody if the test runs in the wrong place.
const OUTSIDE: [&str; 5] = [
    "1.1.1.1:53",
    "192.0.2.1:9",
    "10.0.0.1:9",
    "192.168.0.1:9",
    "[2606:4700::1111]:53",
];

/// Only [`Enclosed::check`] makes one, and whoever starts a crawler needs one.
pub(crate) struct Enclosed {
    before: Counts,
}

/// What the kernel has counted in this namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Counts {
    /// Somebody wanted to send something to where there is no route.
    without_a_way: u64,
    /// A datagram came to a port at which nobody listens.
    to_nobody: u64,
}

impl Counts {
    fn now() -> Self {
        let four = read_to_string("/proc/self/net/snmp").unwrap();
        let six = read_to_string("/proc/self/net/snmp6").unwrap();
        // Of each protocol, one line has the names and the next one the numbers.
        let of_four = |protocol: &str, name: &str| -> u64 {
            let mut lines = four.lines().filter(|line| line.starts_with(protocol));
            let (names, numbers) = (lines.next().unwrap(), lines.next().unwrap());
            let mut both = names.split(' ').zip(numbers.split(' '));
            let (_, number) = both.find(|(this, _)| *this == name).expect(name);
            number.parse().unwrap()
        };
        let of_six = |name: &str| -> u64 {
            let mut lines = six.lines().map(|line| line.split_whitespace());
            let mut line = lines
                .find(|line| line.clone().next() == Some(name))
                .expect(name);
            line.nth(1).unwrap().parse().unwrap()
        };
        Self {
            without_a_way: of_four("Ip:", "OutNoRoutes") + of_six("Ip6OutNoRoutes"),
            to_nobody: of_four("Udp:", "NoPorts") + of_six("Udp6NoPorts"),
        }
    }
}

impl Enclosed {
    /// # Panics
    ///
    /// If there is a way out.
    pub(crate) fn check() -> Self {
        let devices = read_to_string("/proc/self/net/dev").unwrap();
        // The first two lines are the head of the table.
        let devices: Vec<_> = (devices.lines().skip(2))
            .filter_map(|line| line.split(':').next())
            .map(str::trim)
            .collect();
        assert_eq!(
            devices,
            ["lo"],
            "only a network namespace of its own will do"
        );

        let before = Counts::now();
        for outside in OUTSIDE {
            let outside: SocketAddr = outside.parse().unwrap();
            let any = if outside.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            let connected = UdpSocket::bind(any).unwrap().connect(outside);
            is_unreachable(outside, connected);
            is_unreachable(outside, TcpStream::connect(outside));
        }
        let after = Counts::now();
        assert!(
            after.without_a_way > before.without_a_way,
            "the kernel doesn't count what has no way: {before:?}, {after:?}"
        );
        Self { before: after }
    }

    /// From now on, all packets from and to this port get lost, as if a cable were cut. Whoever has a
    /// connection hears nothing of it. It needs `sudo` without a password, as on GitHub's machines. The
    /// rule belongs to this namespace and changes nothing elsewhere.
    pub(crate) fn cut(&self, port: u16) -> Cut {
        let cut = Cut { port };
        assert!(cut.rules("--insert"), "sudo iptables");
        cut
    }

    /// Each datagram of the crawlers went to somebody of the made-up network, and they never tried to
    /// reach anybody else. For as long as they run: what is sent to one that has ended counts too.
    pub(crate) fn nobody_tried_to_leave(&self) {
        assert_eq!(Counts::now(), self.before);
    }

    /// The same for crawlers that end on the way. What was meant for one of them then comes to nobody,
    /// so this says nothing about datagrams within the made-up network.
    pub(crate) fn nobody_had_a_way_out(&self) {
        assert_eq!(Counts::now().without_a_way, self.before.without_a_way);
    }
}

/// The ports from which somebody has a connection to this one, as the kernel of that side sees it. It
/// has none any more once it has closed it, whether the other side knows or not. And how many bytes of
/// it the other side has not acknowledged: only then does the kernel send again, and give up some day.
pub(crate) fn connected_to(port: u16) -> BTreeMap<u16, u64> {
    let port_of = |address: &str| {
        let (_, port) = address.split_once(':').expect("an address and a port");
        u16::from_str_radix(port, 16).expect("a port")
    };
    let table = read_to_string("/proc/self/net/tcp").unwrap();
    let lines = table.lines().skip(1).map(|line| {
        let mut fields = line.split_whitespace().skip(1);
        let mut field = || {
            fields
                .next()
                .expect("two addresses, the state, and the queues")
        };
        (field(), field(), field(), field())
    });
    lines
        .filter(|(_, to, state, _)| port_of(to) == port && *state == "01")
        .map(|(from, _, _, queues)| {
            let (sent, _) = queues.split_once(':').expect("what is sent, and what came");
            let sent = u64::from_str_radix(sent, 16).expect("a number of bytes");
            (port_of(from), sent)
        })
        .collect()
}

/// It is mended when this is dropped.
pub(crate) struct Cut {
    port: u16,
}

impl Cut {
    fn rules(&self, change: &str) -> bool {
        ["--source-port", "--destination-port"].iter().all(|side| {
            let status = Command::new("sudo")
                .args(["--non-interactive", "iptables", change, "INPUT"])
                .args(["--protocol", "tcp", side, &self.port.to_string()])
                .args(["--jump", "DROP"])
                .status();
            status.is_ok_and(|status| status.success())
        })
    }
}

impl Drop for Cut {
    fn drop(&mut self) {
        self.rules("--delete");
    }
}

fn is_unreachable<T>(outside: SocketAddr, result: std::io::Result<T>) {
    match result {
        Ok(_) => panic!("there is a way to {outside}"),
        Err(error) => assert_eq!(error.kind(), ErrorKind::NetworkUnreachable, "{outside}"),
    }
}
