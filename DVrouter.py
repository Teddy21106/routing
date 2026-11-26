####################################################
# DVrouter.py
# Name: Hà Công Minh
# HUID: 24020569
#####################################################

import json
from router import Router
from packet import Packet


class DVrouter(Router):
    INFINITY = 16

    def __init__(self, addr, heartbeat_time):
        Router.__init__(self, addr)  
        self.heartbeat_time = heartbeat_time
        self.last_time = 0

        self.neighbors = {}
        self.remote_vectors = {}
        self.routes = {self.addr: (0, None)}

    def _encode_vector_for(self, target_port):
        advertised = {}
        for dst, (cost, egress_port) in self.routes.items():
            advertised[dst] = self.INFINITY if egress_port == target_port else cost
        return json.dumps(advertised)

    def _notify_neighbors(self):
        for port, (peer_addr, _) in self.neighbors.items():
            payload = self._encode_vector_for(port)
            self.send(port, Packet(Packet.ROUTING, self.addr, peer_addr, payload))

    def _recalculate_routes(self):
        candidates = {self.addr: (0, "", None)}

        for port, (peer_addr, direct_cost) in self.neighbors.items():
            if direct_cost < self.INFINITY:
                choice = (direct_cost, peer_addr, port)
                if peer_addr not in candidates or choice[:2] < candidates[peer_addr][:2]:
                    candidates[peer_addr] = choice

        for port, (peer_addr, direct_cost) in self.neighbors.items():
            peer_vec = self.remote_vectors.get(peer_addr, {})
            for dst, peer_cost in peer_vec.items():
                total = direct_cost + peer_cost
                if total >= self.INFINITY:
                    continue
                choice = (total, peer_addr, port)
                if dst not in candidates or choice[:2] < candidates[dst][:2]:
                    candidates[dst] = choice

        updated = {dst: (cost, port) for dst, (cost, _, port) in candidates.items()}

        if updated != self.routes:
            self.routes = updated
            self._notify_neighbors()
            return True
        return False

    def handle_packet(self, port, packet):
        if packet.is_traceroute:
            entry = self.routes.get(packet.dst_addr)
            if entry is not None and entry[1] is not None:
                self.send(entry[1], packet)
            return

        link_info = self.neighbors.get(port)
        if link_info is None:
            return

        sender_addr = link_info[0]
        received_vec = json.loads(packet.content)
        if self.remote_vectors.get(sender_addr) != received_vec:
            self.remote_vectors[sender_addr] = received_vec
            self._recalculate_routes()

    def handle_new_link(self, port, endpoint, cost):
        self.neighbors[port] = (endpoint, cost)
        if not self._recalculate_routes():
            payload = self._encode_vector_for(port)
            self.send(port, Packet(Packet.ROUTING, self.addr, endpoint, payload))

    def handle_remove_link(self, port):
        removed = self.neighbors.pop(port, None)
        if removed is not None:
            self.remote_vectors.pop(removed[0], None)
        self._recalculate_routes()

    def handle_time(self, time_ms):
        if time_ms - self.last_time >= self.heartbeat_time:
            self.last_time = time_ms
            self._notify_neighbors()

    def __repr__(self):
        return f"DVrouter({self.addr}: {self.routes})"