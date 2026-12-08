package storage

type Iterator interface {
	Next() bool // наличие следующей записи, если нет - false
	Key() string
	Value() []byte
	Tombstone() bool
	Err() error
	Close() error
}

type merged struct {
	cursor
	sources []Iterator
	live    []bool
}

func merge(sources []Iterator) *merged {
	m := &merged{sources: sources, live: make([]bool, len(sources))}
	for n := range sources {
		m.advance(n)
	}
	return m
}
func (m *merged) advance(n int) {
	s := m.sources[n]
	m.live[n] = s.Next()
	if err := s.Err(); err != nil {
		m.err = err
	}
}
func (m *merged) Next() bool {
	for m.err == nil {
		winner := -1
		for n, s := range m.sources {
			if m.live[n] && (winner < 0 || s.Key() < m.sources[winner].Key()) {
				winner = n
			}
		}
		if winner < 0 {
			return false
		}
		s := m.sources[winner]
		k := s.Key()
		deleted := s.Tombstone()
		if !deleted {
			m.entry = entry{key: k, value: s.Value()}
		}
		for n, s := range m.sources {
			if m.live[n] && s.Key() == k {
				m.advance(n)
			}
		}
		if !deleted && m.err == nil {
			return true
		}
	}
	return false
}
func (m *merged) Close() error {
	var err error
	for _, s := range m.sources {
		if e := s.Close(); e != nil {
			err = e
		}
	}
	m.sources = nil
	return err
}
