package defs

import "sync"

// State Machine Data
// Holds the in-memory account balances for this shard
type ShardData struct {
	Balances map[string]uint64
	Mu       sync.RWMutex
}

// 2-Phase Locking (2PL)

// to keep track of active locks on accounts to prevent conflicts
type LockTable struct {
	// Key: AccountID, Value: TransactionID
	Locks map[string]string
	Mu    sync.Mutex
}

func NewLockTable() *LockTable {
	return &LockTable{
		Locks: make(map[string]string),
	}
}

// Write-Ahead Log (WAL)

// Stores the original balance so we can rollback if a transaction fails
type UndoLogEntry struct {
	Account      string
	PrevBalance  uint64
	IsLockHolder bool
}

type WAL struct {
	// Key: TransactionID, Value: Undo Info
	Logs map[string]UndoLogEntry
	Mu   sync.Mutex
}

// Status of a slot in the Paxos Log
type LogStatus int

const (
	StatusEmpty     LogStatus = 0
	StatusAccepted  LogStatus = 1
	StatusCommitted LogStatus = 2
	StatusExecuted  LogStatus = 3
)

type LogSlot struct {
	SeqNum  uint64
	Status  LogStatus
	Command interface{}
}
