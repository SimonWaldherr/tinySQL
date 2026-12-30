#include "textflag.h"
#include "vector_packed_arm64.h"

// A single row writes both sums to the return slots. A batch advances
// through slice headers in R5 and writes consecutive pairs to R3.
TEXT ·packedCosineNEON(SB), NOSPLIT|NOFRAME, $0-64
	MOVD data_base+0(FP), R0
	MOVD query_len+32(FP), R1
	MOVD query_base+24(FP), R2
	MOVD $dot+48(FP), R3
	MOVD $1, R4
	B packedCosineRows<>(SB)

TEXT ·packedCosineBatchNEON(SB), NOSPLIT|NOFRAME, $0-72
	MOVD data_base+0(FP), R5
	MOVD data_len+8(FP), R4
	MOVD query_len+32(FP), R1
	MOVD query_base+24(FP), R2
	MOVD out_base+48(FP), R3
	MOVD (R5), R0
	MOVD R1, R6
	MOVD R2, R7
	B packedCosineRows<>(SB)

// Process 16 coordinates per iteration. V16..V23 accumulate the dot
// product and V24..V31 the squared norm. Both reductions must match
// vectorDotNEON, including its rounding order for tied distances.
TEXT packedCosineRows<>(SB), NOSPLIT|NOFRAME, $0-0
row:
	// BLOB payloads need not be adjacent. Fetch the start of a later
	// row while the current one is in flight, staying inside the batch.
	CMP $6, R4
	BLS init
	MOVD 144(R5), R8
	PRFM (R8), PLDL1KEEP
	CMP $64, R1
	BLT init
	PRFM 128(R8), PLDL1KEEP
init:
	VEOR V16.B16, V16.B16, V16.B16
	VEOR V17.B16, V17.B16, V17.B16
	VEOR V18.B16, V18.B16, V18.B16
	VEOR V19.B16, V19.B16, V19.B16
	VEOR V20.B16, V20.B16, V20.B16
	VEOR V21.B16, V21.B16, V21.B16
	VEOR V22.B16, V22.B16, V22.B16
	VEOR V23.B16, V23.B16, V23.B16
	VEOR V24.B16, V24.B16, V24.B16
	VEOR V25.B16, V25.B16, V25.B16
	VEOR V26.B16, V26.B16, V26.B16
	VEOR V27.B16, V27.B16, V27.B16
	VEOR V28.B16, V28.B16, V28.B16
	VEOR V29.B16, V29.B16, V29.B16
	VEOR V30.B16, V30.B16, V30.B16
	VEOR V31.B16, V31.B16, V31.B16

loop:
	VLD1.P 64(R0), [V0.S4, V1.S4, V2.S4, V3.S4]
	VLD1.P 64(R2), [V12.D2, V13.D2, V14.D2, V15.D2]
	WIDEN_PACKED_16
	VLD1.P 64(R2), [V0.D2, V1.D2, V2.D2, V3.D2]

	VFMLA V4.D2, V12.D2, V16.D2
	VFMLA V5.D2, V13.D2, V17.D2
	VFMLA V6.D2, V14.D2, V18.D2
	VFMLA V7.D2, V15.D2, V19.D2
	VFMLA V8.D2, V0.D2, V20.D2
	VFMLA V9.D2, V1.D2, V21.D2
	VFMLA V10.D2, V2.D2, V22.D2
	VFMLA V11.D2, V3.D2, V23.D2
	VFMLA V4.D2, V4.D2, V24.D2
	VFMLA V5.D2, V5.D2, V25.D2
	VFMLA V6.D2, V6.D2, V26.D2
	VFMLA V7.D2, V7.D2, V27.D2
	VFMLA V8.D2, V8.D2, V28.D2
	VFMLA V9.D2, V9.D2, V29.D2
	VFMLA V10.D2, V10.D2, V30.D2
	VFMLA V11.D2, V11.D2, V31.D2
	SUBS $16, R1
	BNE loop

	VFADD V20.D2, V16.D2, V16.D2
	VFADD V21.D2, V17.D2, V17.D2
	VFADD V22.D2, V18.D2, V18.D2
	VFADD V23.D2, V19.D2, V19.D2
	VFADD V28.D2, V24.D2, V24.D2
	VFADD V29.D2, V25.D2, V25.D2
	VFADD V30.D2, V26.D2, V26.D2
	VFADD V31.D2, V27.D2, V27.D2
	VFADD V18.D2, V16.D2, V16.D2
	VFADD V19.D2, V17.D2, V17.D2
	VFADD V26.D2, V24.D2, V24.D2
	VFADD V27.D2, V25.D2, V25.D2
	VFADD V17.D2, V16.D2, V16.D2
	VFADD V25.D2, V24.D2, V24.D2
	VFADDP V16.D2, V16.D2, V0.D2
	VFADDP V24.D2, V24.D2, V1.D2
	FSTPD.P (F0, F1), 16(R3)
	SUBS $1, R4
	BEQ done
	ADD $24, R5
	MOVD (R5), R0
	MOVD R6, R1
	MOVD R7, R2
	B row
done:
	RET
