package main

import "fmt"

var (
	ErrNotLeader          = fmt.Errorf("node is not the leader")
	ErrClusterUnavailable = fmt.Errorf("cluster unavailable")
)
