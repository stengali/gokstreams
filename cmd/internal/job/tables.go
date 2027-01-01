package job

// Deleted says which numbers stand for a deletion in the jobs "tables" and
// "foreign".
func Deleted(v []byte) bool { return len(v) > 0 && v[len(v)-1] == '7' }
