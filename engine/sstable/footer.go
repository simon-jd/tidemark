package sstable

import (
	"encoding/binary"
	"hash/crc32"
)

const (
	magic         = "TMK-SST1"
	formatVersion = 1
	footerSize    = 8 + 4 + 4 + 8*3 + checksumSize
)

type footer struct {
	blocks                       uint32
	indexStart, filterStart, end int64
}

func (f footer) encode() []byte {
	b := append(make([]byte, 0, footerSize), magic...)
	b = binary.LittleEndian.AppendUint32(b, formatVersion)
	b = binary.LittleEndian.AppendUint32(b, f.blocks)
	b = binary.LittleEndian.AppendUint64(b, uint64(f.indexStart))
	b = binary.LittleEndian.AppendUint64(b, uint64(f.filterStart))
	b = binary.LittleEndian.AppendUint64(b, uint64(f.end))
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}
func decodeFooter(b []byte, size int64) (footer, error) {
	if len(b) != footerSize || string(b[:8]) != magic || binary.LittleEndian.Uint32(b[8:]) != formatVersion ||
		binary.LittleEndian.Uint32(b[footerSize-4:]) != crc32.Checksum(b[:footerSize-4], crcTable) {
		return footer{}, ErrCorrupt
	}
	f := footer{
		blocks:      binary.LittleEndian.Uint32(b[12:]),
		indexStart:  int64(binary.LittleEndian.Uint64(b[16:])),
		filterStart: int64(binary.LittleEndian.Uint64(b[24:])),
		end:         int64(binary.LittleEndian.Uint64(b[32:])),
	}
	if f.blocks == 0 || f.indexStart <= 0 || f.indexStart >= f.filterStart || f.filterStart >= f.end || f.end != size-footerSize {
		return footer{}, ErrCorrupt
	}
	return f, nil
}
