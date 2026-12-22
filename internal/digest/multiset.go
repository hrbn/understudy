package digest

import (
	"math/bits"

	"github.com/hrbn/understudy/internal/model"
)

// add returns sum + rowHash modulo 2^128. A sum, unlike XOR, keeps duplicate rows
// from cancelling each other out.
func add(sum model.Hash128, rowHash model.Hash128) model.Hash128 {
	low, carry := bits.Add64(sum.Lo, rowHash.Lo, 0)
	high, _ := bits.Add64(sum.Hi, rowHash.Hi, carry)
	return model.Hash128{Hi: high, Lo: low}
}
