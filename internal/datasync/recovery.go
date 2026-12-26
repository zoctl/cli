package datasync

// RecoveryKey binds local history to the data and DNS in a move, even
// when a subsequent sync has different limits.
func (m Move) RecoveryKey() string { return m.identity() }
