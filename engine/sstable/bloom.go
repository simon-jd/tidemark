package sstable

const probes = 7

// Use a deterministic FNV accumulator and a final avalanche. The filter
// is persisted, so it cannot use a per-process randomized hash seed.
func hashKey(k []byte) uint64 {
	var x uint64 = 14695981039346656037
	for _, b := range k {
		x = (x ^ uint64(b)) * 1099511628211
	}
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
func makeFilter(hashes []uint64) []byte {
	p := make([]byte, max(8, (len(hashes)*10+7)/8))
	n := uint64(len(p)) * 8
	for _, h := range hashes {
		step := (h >> 32) | 1
		for range probes {
			bit := h % n
			p[bit/8] |= 1 << (bit % 8)
			h += step
		}
	}
	return p
}
func mayContain(filter, user []byte) bool {
	n := uint64(len(filter)) * 8
	h := hashKey(user)
	step := (h >> 32) | 1
	for range probes {
		bit := h % n
		if filter[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
		h += step
	}
	return true
}
