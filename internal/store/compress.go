package store

import (
	"fmt"

	"github.com/klauspost/compress/zstd"
)

// Encoding says how a value is stored in the database's enc column.
// Every row records its own encoding, so rows written with compression on
// and off can live side by side, and turning compression on or off never
// makes existing data unreadable.
const (
	encRaw  = 0 // stored as-is
	encZstd = 1 // compressed with Zstandard
)

// minCompressSize: values smaller than this are stored raw. For a few
// hundred bytes the saving is tiny and not worth the CPU.
const minCompressSize = 512

// zstd encoders and decoders are expensive to create but safe to share
// between goroutines when used with EncodeAll/DecodeAll, so there is one of
// each for the whole program.
var (
	zEncoder, _ = zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault), // ≈ zstd level 3: fast, good ratio
		zstd.WithEncoderCRC(false),               // SQLite already protects the data
	)
	zDecoder, _ = zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),     // 0 = one per CPU core
		zstd.WithDecoderMaxMemory(256<<20), // refuse "zip bombs" that inflate hugely
	)
)

// encodeValue picks how to store value. It returns the bytes to store and
// their encoding. Compression is skipped when it would not save at least
// 1/8 of the size: random or already-compressed data (JPEG, gzip) does not
// shrink, and storing it raw makes reading it back free.
func encodeValue(value []byte, compress bool) ([]byte, int) {
	if !compress || len(value) < minCompressSize {
		return value, encRaw
	}
	out := zEncoder.EncodeAll(value, make([]byte, 0, len(value)/2))
	if len(out) > len(value)-len(value)/8 {
		return value, encRaw
	}
	return out, encZstd
}

// decodeValue reverses encodeValue. rawSize is the original length, used to
// allocate the output buffer exactly once.
func decodeValue(data []byte, enc int, rawSize int) ([]byte, error) {
	switch enc {
	case encRaw:
		return data, nil
	case encZstd:
		out, err := zDecoder.DecodeAll(data, make([]byte, 0, rawSize))
		if err != nil {
			return nil, fmt.Errorf("decompress value: %w", err)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown value encoding %d", enc)
	}
}
