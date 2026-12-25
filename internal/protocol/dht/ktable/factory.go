package ktable

import (
	"net/netip"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/ktable/btree"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/fx"
)

type Params struct {
	fx.In
	NodeID ID `name:"dht_node_id"`
}

type Result struct {
	fx.Out
	Table                Table
	NodesCountGauge      prometheus.Collector `group:"prometheus_collectors"`
	NodesAddedCounter    prometheus.Collector `group:"prometheus_collectors"`
	NodesDroppedCounter  prometheus.Collector `group:"prometheus_collectors"`
	HashesCountGauge     prometheus.Collector `group:"prometheus_collectors"`
	HashesAddedCounter   prometheus.Collector `group:"prometheus_collectors"`
	HashesDroppedCounter prometheus.Collector `group:"prometheus_collectors"`
	OverLimitCounter     prometheus.Collector `group:"prometheus_collectors"`
}

const (
	nodesK  = 80
	hashesK = 80
)

func New(p Params) Result {
	rm := &reverseMap{addrs: make(map[string]*infoForAddr)}
	overLimit := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Subsystem: subsystem,
		Name:      "over_limit_total",
		Help:      "Total number of peers of a hash that were replaced, because there were too many.",
	}, []string{"entity"})
	replacedPeers := overLimit.WithLabelValues("peer")
	nodes := nodeKeyspace{
		keyspace: newKeyspace[netip.AddrPort, NodeOption, Node, *node](
			p.NodeID,
			nodesK,
			func(id ID, addr netip.AddrPort) *node {
				return &node{
					nodeBase: nodeBase{
						id:   id,
						addr: addr,
					},
					discoveredAt: time.Now(),
					reverseMap:   rm,
				}
			},
		),
	}
	nodesCollector := patchPrometheusCollector("nodes", &nodes.keyspace)
	hashes := hashKeyspace{
		keyspace: newKeyspace[[]HashPeer, HashOption, Hash, *hash](
			p.NodeID,
			hashesK,
			func(id ID, peers []HashPeer) *hash {
				h := &hash{
					id:            id,
					discoveredAt:  time.Now(),
					reverseMap:    rm,
					replacedPeers: replacedPeers,
				}
				h.update(peers)

				return h
			},
		),
	}
	hashesCollector := patchPrometheusCollector("hashes", &hashes.keyspace)

	return Result{
		Table: &table{
			origin:  p.NodeID,
			nodesK:  nodesK,
			hashesK: hashesK,
			nodes:   nodes,
			hashes:  hashes,
			addrs:   rm,
		},
		NodesCountGauge:      nodesCollector.CountGauge,
		NodesAddedCounter:    nodesCollector.AddedCounter,
		NodesDroppedCounter:  nodesCollector.DroppedCounter,
		HashesCountGauge:     hashesCollector.CountGauge,
		HashesAddedCounter:   hashesCollector.AddedCounter,
		HashesDroppedCounter: hashesCollector.DroppedCounter,
		OverLimitCounter:     overLimit,
	}
}

const (
	namespace = "bitmagnet"
	subsystem = "dht_ktable"
)

func patchPrometheusCollector[
	Input any,
	Option any,
	ItemPublic keyspaceItem,
	ItemPrivate keyspaceItemPrivate[Input, Option, ItemPublic],
](itemName string, ks *keyspace[Input, Option, ItemPublic, ItemPrivate]) btree.PrometheusCollector {
	collector := btree.PrometheusCollector{
		Btree: ks.btree,
		CountGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      itemName + "_count",
			Help:      "Number of " + itemName + " in routing table.",
		}),
		AddedCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      itemName + "_added",
			Help:      "Total number of " + itemName + " added to routing table.",
		}),
		DroppedCounter: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      itemName + "_dropped",
			Help:      "Total number of " + itemName + " dropped from routing table.",
		}),
	}
	ks.btree = collector

	return collector
}
