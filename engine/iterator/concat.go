package iterator

// Concat opens the next source only when the previous one is exhausted.
// It is used for the ordered, non-overlapping files of a single level.
type Concat struct {
	count, index int
	open         func(int) Source
	current      Source
}

func Concatenate(count int, open func(int) Source) *Concat {
	it := &Concat{count: count, open: open}
	it.advance()
	return it
}
func (it *Concat) advance() {
	for it.index < it.count {
		it.current = it.open(it.index)
		it.index++
		if it.current.Valid() || it.current.Err() != nil {
			return
		}
	}
	it.current = nil
}
func (it *Concat) Valid() bool { return it.current != nil && it.current.Valid() }
func (it *Concat) Err() error {
	if it.current == nil {
		return nil
	}
	return it.current.Err()
}
func (it *Concat) Key() []byte   { return it.current.Key() }
func (it *Concat) Value() []byte { return it.current.Value() }
func (it *Concat) Next() {
	it.current.Next()
	if !it.current.Valid() && it.current.Err() == nil {
		it.advance()
	}
}
