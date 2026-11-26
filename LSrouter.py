####################################################
# LSrouter.py
# Name: Hà Công Minh
# HUID: 24020569
#####################################################

import json
import heapq
from router import Router
from packet import Packet


class LSrouter(Router):
    def __init__(self, addr, heartbeat_time):
        Router.__init__(self, addr)  
        self.heartbeat_time = heartbeat_time
        self.last_time = 0

        self.neighbors = {}
        self.seq = 0

        self.topology = {self.addr: (0, {})}
        self.next_hop_port = {}

    def _emit_own_lsp(self):
        adj = {peer: cost for peer, cost in self.neighbors.values()}
        self.seq += 1
        self.topology[self.addr] = (self.seq, adj)

        raw_msg = json.dumps([self.addr, self.seq, adj])
        for port, (peer_addr, _) in self.neighbors.items():
            self.send(port, Packet(Packet.ROUTING, self.addr, peer_addr, raw_msg))

    def _sync_topology_to(self, port, peer_addr):
        for node, (node_seq, node_adj) in self.topology.items():
            if node != self.addr:
                raw_msg = json.dumps([node, node_seq, node_adj])
                self.send(port, Packet(Packet.ROUTING, self.addr, peer_addr, raw_msg))

    def _rebuild_forwarding_table(self):
        min_cost = {self.addr: 0}
        table = {}
        heap = []

        for port, (peer_addr, cost) in self.neighbors.items():
            if cost < min_cost.get(peer_addr, float("inf")):
                min_cost[peer_addr] = cost
                table[peer_addr] = port
                heapq.heappush(heap, (cost, peer_addr, port))

        while heap:
            cost_u, u, egress_port = heapq.heappop(heap)
            if cost_u > min_cost.get(u, float("inf")):
                continue

            record = self.topology.get(u)
            if record is None:
                continue

            _, adj = record
            for v, weight in adj.items():
                if v in self.topology and u not in self.topology[v][1]:
                    continue

                candidate = cost_u + weight
                if candidate < min_cost.get(v, float("inf")):
                    min_cost[v] = candidate
                    table[v] = egress_port
                    heapq.heappush(heap, (candidate, v, egress_port))

        self.next_hop_port = table

    def handle_packet(self, port, packet):
        if packet.is_traceroute:
            out_port = self.next_hop_port.get(packet.dst_addr)
            if out_port is not None:
                self.send(out_port, packet)
            return

        if port not in self.neighbors:
            return

        origin, incoming_seq, adj = json.loads(packet.content)
        if origin == self.addr:
            return

        known_seq = self.topology[origin][0] if origin in self.topology else -1
        if incoming_seq > known_seq:
            self.topology[origin] = (incoming_seq, adj)
            self._rebuild_forwarding_table()

            for out_port, (peer_addr, _) in self.neighbors.items():
                if out_port != port:
                    fwd = Packet(Packet.ROUTING, self.addr, peer_addr, packet.content)
                    self.send(out_port, fwd)

    def handle_new_link(self, port, endpoint, cost):
        self.neighbors[port] = (endpoint, cost)
        self._emit_own_lsp()
        self._sync_topology_to(port, endpoint)
        self._rebuild_forwarding_table()

    def handle_remove_link(self, port):
        self.neighbors.pop(port, None)
        self._emit_own_lsp()
        self._rebuild_forwarding_table()

    def handle_time(self, time_ms):
        if time_ms - self.last_time >= self.heartbeat_time:
            self.last_time = time_ms
            self._emit_own_lsp()

    def __repr__(self):
        return f"LSrouter({self.addr}, seq={self.seq}, nodes={list(self.topology)})"