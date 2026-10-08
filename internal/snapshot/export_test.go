package snapshot

// IndexLen returns the length and capacity of the source's deadline
// index, which must hold exactly its stored entries.
func (s *Store) IndexLen(source string) (n, capacity int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	src := s.sources[source]
	return len(src.expiry), cap(src.expiry)
}
