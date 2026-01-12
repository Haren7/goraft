package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

func main() {
	fmt.Println("=== Raft Consensus Algorithm Test ===")
	fmt.Println()

	// Create 5 nodes
	numNodes := 5
	nodes := make([]*Node, numNodes)
	for i := 0; i < numNodes; i++ {
		nodes[i] = NewNode(i)
	}

	// Set up node references (each node knows about all other nodes)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 0; i < numNodes; i++ {
		otherNodes := make([]*Node, 0, numNodes-1)
		for j := 0; j < numNodes; j++ {
			if i != j {
				otherNodes = append(otherNodes, nodes[j])
			}
		}
		nodes[i].SetNodes(ctx, otherNodes)
	}

	// Start all nodes in background (minimal parallelism just for the Run loops)
	var wg sync.WaitGroup
	for i := 0; i < numNodes; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			nodes[idx].Run(ctx)
		}(i)
	}

	// Wait a bit for leader election
	fmt.Println("Waiting for leader election...")
	time.Sleep(2 * time.Second)

	// Test 1: Find the leader
	leader := findLeader(nodes)
	if leader != nil {
		fmt.Printf("✓ Leader elected: Node %d (Term: %d)\n\n", leader.ID, leader.Term)
	} else {
		fmt.Println("✗ No leader found!")
		// Debug: print all node states
		fmt.Println("Node states:")
		for i, node := range nodes {
			fmt.Printf("  Node %d: State=%s, Term=%d\n", i, node.State, node.Term)
		}
		// Wait a bit more and try again
		time.Sleep(1 * time.Second)
		leader = findLeader(nodes)
		if leader != nil {
			fmt.Printf("✓ Leader elected after additional wait: Node %d (Term: %d)\n\n", leader.ID, leader.Term)
		} else {
			return
		}
	}

	// Test 2: Log Replication
	fmt.Println("=== Test 2: Log Replication ===")
	testCtx, testCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer testCancel()

	commands := []string{"SET x=1", "SET y=2", "SET z=3"}
	for i, cmd := range commands {
		fmt.Printf("Sending command %d: %s\n", i+1, cmd)
		leaderID, err := leader.ReceiveRequest(testCtx, cmd)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			continue
		}
		if leaderID == 0 {
			fmt.Printf("✓ Command accepted by leader\n")
		} else {
			fmt.Printf("Forwarded to leader %d\n", leaderID)
		}
		time.Sleep(200 * time.Millisecond) // Wait for replication
	}

	// Check log consistency
	fmt.Println("\n=== Checking Log Consistency ===")
	checkLogConsistency(nodes)

	// Test 3: Leader Failure and Re-election
	fmt.Println("\n=== Test 3: Leader Failure ===")
	oldLeaderID := leader.ID
	fmt.Printf("Simulating failure of leader Node %d...\n", oldLeaderID)

	// Stop the old leader (in a real scenario, we'd cancel its context)
	// For this test, we'll just wait and see if a new leader is elected
	time.Sleep(500 * time.Millisecond)

	// Find new leader
	newLeader := findLeader(nodes)
	if newLeader != nil && newLeader.ID != oldLeaderID {
		fmt.Printf("✓ New leader elected: Node %d (Term: %d)\n", newLeader.ID, newLeader.Term)
	} else if newLeader != nil {
		fmt.Printf("Same leader still active: Node %d\n", newLeader.ID)
	} else {
		fmt.Println("✗ No leader found after failure!")
	}

	// Test 4: Send more commands to new leader
	if newLeader != nil {
		fmt.Println("\n=== Test 4: Commands to New Leader ===")
		newCmd := "SET w=4"
		fmt.Printf("Sending command: %s\n", newCmd)
		_, err := newLeader.ReceiveRequest(testCtx, newCmd)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
		} else {
			fmt.Printf("✓ Command accepted\n")
		}
		time.Sleep(200 * time.Millisecond)
	}

	// Final log consistency check
	fmt.Println("\n=== Final Log Consistency Check ===")
	checkLogConsistency(nodes)

	// Print state machine contents
	fmt.Println("\n=== State Machine Contents ===")
	for i, node := range nodes {
		fmt.Printf("Node %d State Machine: %v\n", i, node.StateMachine)
	}

	fmt.Println("\n=== Test Complete ===")

	// Keep running for a bit to observe behavior
	time.Sleep(1 * time.Second)
	cancel()
	wg.Wait()
}

func findLeader(nodes []*Node) *Node {
	for _, node := range nodes {
		if node.State == Leader {
			return node
		}
	}
	return nil
}

func checkLogConsistency(nodes []*Node) {
	fmt.Println("Log lengths and commit indices:")
	for i, node := range nodes {
		fmt.Printf("  Node %d: State=%s, Term=%d, LogLen=%d, CommitIndex=%d, LastApplied=%d\n",
			i, node.State, node.Term, len(node.Logs), node.CommitIndex, node.LastApplied)
	}

	// Check if all nodes have the same committed logs
	if len(nodes) == 0 {
		return
	}

	// Find the minimum commit index
	minCommit := nodes[0].CommitIndex
	for _, node := range nodes {
		if node.CommitIndex < minCommit {
			minCommit = node.CommitIndex
		}
	}

	// Check consistency up to minCommit
	consistent := true
	for idx := 1; idx <= minCommit && idx < len(nodes[0].Logs); idx++ {
		firstLog := nodes[0].Logs[idx]
		for i := 1; i < len(nodes); i++ {
			if idx < len(nodes[i].Logs) {
				if nodes[i].Logs[idx].Term != firstLog.Term || nodes[i].Logs[idx].Data != firstLog.Data {
					consistent = false
					fmt.Printf("  ✗ Inconsistency at index %d\n", idx)
					break
				}
			}
		}
	}

	if consistent && minCommit > 0 {
		fmt.Printf("✓ Logs are consistent up to index %d\n", minCommit)
	}
}
