#include "textflag.h"
#include "vector_packed_arm64.h"

// Subtract in float64 before squaring to retain small differences between
// nearby vectors. Use the same eight accumulators as vectorL2SquaredNEON.
TEXT ·packedL2BatchNEON(SB), NOSPLIT|NOFRAME, $0-72
	MOVD data_base+0(FP), R5
	MOVD data_len+8(FP), R4
	MOVD out_base+48(FP), R3
row:
	MOVD (R5), R0
	MOVD query_len+32(FP), R1
	MOVD query_base+24(FP), R2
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
loop:
	VLD1.P 64(R0), [V0.S4, V1.S4, V2.S4, V3.S4]
	VLD1.P 64(R2), [V12.D2, V13.D2, V14.D2, V15.D2]
	WIDEN_PACKED_16
	VLD1.P 64(R2), [V0.D2, V1.D2, V2.D2, V3.D2]
	WORD $0x4eecd484 // fsub v4.2d, v4.2d, v12.2d
	VFMLA V4.D2, V4.D2, V16.D2
	WORD $0x4eedd4a5 // fsub v5.2d, v5.2d, v13.2d
	VFMLA V5.D2, V5.D2, V17.D2
	WORD $0x4eeed4c6 // fsub v6.2d, v6.2d, v14.2d
	VFMLA V6.D2, V6.D2, V18.D2
	WORD $0x4eefd4e7 // fsub v7.2d, v7.2d, v15.2d
	VFMLA V7.D2, V7.D2, V19.D2
	WORD $0x4ee0d508 // fsub v8.2d, v8.2d, v0.2d
	VFMLA V8.D2, V8.D2, V20.D2
	WORD $0x4ee1d529 // fsub v9.2d, v9.2d, v1.2d
	VFMLA V9.D2, V9.D2, V21.D2
	WORD $0x4ee2d54a // fsub v10.2d, v10.2d, v2.2d
	VFMLA V10.D2, V10.D2, V22.D2
	WORD $0x4ee3d56b // fsub v11.2d, v11.2d, v3.2d
	VFMLA V11.D2, V11.D2, V23.D2
	SUBS $16, R1
	BNE loop

	VFADD V20.D2, V16.D2, V16.D2
	VFADD V21.D2, V17.D2, V17.D2
	VFADD V22.D2, V18.D2, V18.D2
	VFADD V23.D2, V19.D2, V19.D2
	VFADD V18.D2, V16.D2, V16.D2
	VFADD V19.D2, V17.D2, V17.D2
	VFADD V17.D2, V16.D2, V16.D2
	VFADDP V16.D2, V16.D2, V0.D2
	FMOVD.P F0, 8(R3)
	ADD $24, R5
	SUBS $1, R4
	BNE row
	RET
