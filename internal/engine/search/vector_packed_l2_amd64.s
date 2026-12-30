#include "textflag.h"

// Match vectorL2SquaredSSE2's four accumulators. The query may be
// unaligned, so load each pair before subtracting.
#define PAIR(src, q, sum) \
	CVTPS2PD src(SI), X4; \
	MOVUPD q(DI), X5; \
	SUBPD X5, X4; \
	MULPD X4, X4; \
	ADDPD X4, sum

TEXT ·packedL2BatchSSE2(SB), NOSPLIT, $0-72
	MOVQ data_base+0(FP), R8
	MOVQ data_len+8(FP), R9
	MOVQ out_base+48(FP), R10
row:
	MOVQ (R8), SI
	MOVQ query_base+24(FP), DI
	MOVQ query_len+32(FP), CX
	XORPD X0, X0
	XORPD X1, X1
	XORPD X2, X2
	XORPD X3, X3
loop:
	PAIR(0, 0, X0)
	PAIR(8, 16, X1)
	PAIR(16, 32, X2)
	PAIR(24, 48, X3)
	ADDQ $32, SI
	ADDQ $64, DI
	SUBQ $8, CX
	JNZ loop

	ADDPD X1, X0
	ADDPD X3, X2
	ADDPD X2, X0
	MOVHLPS X0, X1
	ADDSD X1, X0
	MOVSD X0, (R10)
	ADDQ $24, R8
	ADDQ $8, R10
	DECQ R9
	JNZ row
	RET

// The input consists of complete blocks of sixteen coordinates. Match
// vectorL2SquaredAVX2's reduction order, including its rounding at ties.
TEXT ·packedL2BatchAVX2(SB), NOSPLIT, $0-72
	MOVQ data_base+0(FP), R8
	MOVQ data_len+8(FP), R9
	MOVQ out_base+48(FP), R10
row:
	MOVQ (R8), SI
	MOVQ query_base+24(FP), DI
	MOVQ query_len+32(FP), CX
	VXORPD Y0, Y0, Y0
	VXORPD Y1, Y1, Y1
	VXORPD Y2, Y2, Y2
	VXORPD Y3, Y3, Y3
loop:
	VCVTPS2PD (SI), Y4
	VCVTPS2PD 16(SI), Y5
	VCVTPS2PD 32(SI), Y6
	VCVTPS2PD 48(SI), Y7
	VSUBPD (DI), Y4, Y4
	VSUBPD 32(DI), Y5, Y5
	VSUBPD 64(DI), Y6, Y6
	VSUBPD 96(DI), Y7, Y7
	VFMADD231PD Y4, Y4, Y0
	VFMADD231PD Y5, Y5, Y1
	VFMADD231PD Y6, Y6, Y2
	VFMADD231PD Y7, Y7, Y3
	ADDQ $64, SI
	ADDQ $128, DI
	SUBQ $16, CX
	JNZ loop

	VADDPD Y1, Y0, Y0
	VADDPD Y3, Y2, Y2
	VADDPD Y2, Y0, Y0
	VEXTRACTF128 $1, Y0, X1
	VADDPD X1, X0, X0
	VHADDPD X0, X0, X0
	VMOVSD X0, (R10)
	ADDQ $24, R8
	ADDQ $8, R10
	DECQ R9
	JNZ row
	VZEROUPPER
	RET
