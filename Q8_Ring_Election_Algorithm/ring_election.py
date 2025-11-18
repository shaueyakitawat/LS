"""
Q8: Ring Election Algorithm
Simulates circular process arrangement with ring-based leader election.
"""

import threading
import time
from collections import defaultdict

class RingNode:
    def __init__(self, node_id, num_nodes):
        self.node_id = node_id
        self.num_nodes = num_nodes
        self.next_node_id = (node_id + 1) % num_nodes
        self.is_alive = True
        self.is_coordinator = False
        self.election_active = False
        self.election_message = None
        self.lock = threading.Lock()
        self.all_nodes = {}
    
    def crash(self):
        """Simulate node crash"""
        with self.lock:
            self.is_alive = False
            self.is_coordinator = False
        print(f"[Node {self.node_id}] CRASHED")
    
    def recover(self):
        """Recover from crash"""
        with self.lock:
            self.is_alive = True
        print(f"[Node {self.node_id}] RECOVERED")
    
    def start_election(self):
        """Initiate election by sending message clockwise"""
        if not self.is_alive:
            return
        
        print(f"\n[Node {self.node_id}] Starting RING ELECTION")
        
        with self.lock:
            self.election_active = True
            self.election_message = [self.node_id]
        
        self._pass_message(self.node_id)
    
    def _pass_message(self, message_list):
        """Pass election message to next node clockwise"""
        # Ensure message_list is a list
        if isinstance(message_list, int):
            message_list = [message_list]
        
        next_id = self.next_node_id
        
        # Find next alive node
        checked = 0
        while checked < self.num_nodes:
            if next_id in self.all_nodes and self.all_nodes[next_id].is_alive:
                break
            next_id = (next_id + 1) % self.num_nodes
            checked += 1
        
        if checked >= self.num_nodes:
            # All nodes down
            return
        
        next_node = self.all_nodes[next_id]
        print(f"[Node {self.node_id}] Passing message {message_list} → Node {next_id}")
        threading.Thread(target=next_node._receive_message, args=(message_list,), daemon=True).start()
    
    def _receive_message(self, message_list):
        """Receive election message"""
        if not self.is_alive:
            return
        
        time.sleep(0.1)
        
        with self.lock:
            # Check if this is our message (election complete)
            if self.node_id in message_list and message_list[0] == self.node_id:
                # We are the coordinator
                self.is_coordinator = True
                print(f"\n[Node {self.node_id}] ELECTED as COORDINATOR")
                print(f"[Node {self.node_id}] Election message path: {message_list}")
                self._announce_coordinator()
                return
            
            # Add ourselves and pass on
            new_message = message_list + [self.node_id]
        
        print(f"[Node {self.node_id}] Received message: {message_list}")
        self._pass_message(new_message)
    
    def _announce_coordinator(self):
        """Announce to all nodes"""
        print(f"[Node {self.node_id}] Announcing coordination to all nodes")
        for node in self.all_nodes.values():
            if node.node_id != self.node_id and node.is_alive:
                node._set_coordinator(self.node_id)
    
    def _set_coordinator(self, coordinator_id):
        """Accept coordinator"""
        with self.lock:
            print(f"[Node {self.node_id}] Acknowledged Node {coordinator_id} as coordinator")


def simulate_ring_election():
    """Simulate ring algorithm"""
    print("=== RING ELECTION ALGORITHM ===\n")
    
    num_nodes = 5
    print(f"Creating {num_nodes} nodes in a ring arrangement:")
    print("  Ring: 0 → 1 → 2 → 3 → 4 → 0")
    
    nodes = {}
    for i in range(num_nodes):
        nodes[i] = RingNode(i, num_nodes)
    
    # Link all nodes
    for node in nodes.values():
        node.all_nodes = nodes
    
    print("\n--- SCENARIO 1: Initial Election ---")
    nodes[0].start_election()
    time.sleep(3)
    
    coordinator = next((n for n in nodes.values() if n.is_coordinator), None)
    print(f"Coordinator: Node {coordinator.node_id if coordinator else 'None'}")
    
    print("\n--- SCENARIO 2: Coordinator Crash ---")
    coordinator.crash()
    time.sleep(1)
    
    # Reset all nodes
    for node in nodes.values():
        node.is_coordinator = False
    
    print("\n--- SCENARIO 3: New Election After Crash ---")
    nodes[1].start_election()
    time.sleep(3)
    
    coordinator = next((n for n in nodes.values() if n.is_coordinator), None)
    print(f"New Coordinator: Node {coordinator.node_id if coordinator else 'None'}")
    
    print("\n--- SCENARIO 4: Multiple Node Failures ---")
    crashed_id = coordinator.node_id
    coordinator.crash()
    nodes[(crashed_id + 2) % num_nodes].crash()
    time.sleep(1)
    
    # Reset
    for node in nodes.values():
        node.is_coordinator = False
    
    print("\n--- SCENARIO 5: Election with Node Down ---")
    nodes[(crashed_id + 3) % num_nodes].start_election()
    time.sleep(3)
    
    coordinator = next((n for n in nodes.values() if n.is_coordinator), None)
    print(f"Final Coordinator: Node {coordinator.node_id if coordinator else 'None'}")
    
    print("\n=== SIMULATION COMPLETE ===")


if __name__ == '__main__':
    simulate_ring_election()
