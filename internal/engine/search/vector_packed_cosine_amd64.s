#include "textflag.h"
#include "go_asm.h"

// Keep both reductions in the order used by vectorDotSSE2. The query
// may have only 8-byte alignment, so load it before packed arithmetic.
#define PAIR(src, q, d, n) \
	CVTPS2PD src(SI), X8; \
	MOVUPD q(DI), X9; \
	MULPD X8, X9; \
	MULPD X8, X8; \
	ADDPD X9, d; \
	ADDPD X8, n

#define ROW_SSE2 \
	XORPD X0, X0; \
	XORPD X1, X1; \
	XORPD X2, X2; \
	XORPD X3, X3; \
	XORPD X4, X4; \
	XORPD X5, X5; \
	XORPD X6, X6; \
	XORPD X7, X7; \
loop: \
	PAIR(0, 0, X0, X4); \
	PAIR(8, 16, X1, X5); \
	PAIR(16, 32, X2, X6); \
	PAIR(24, 48, X3, X7); \
	ADDQ $32, SI; \
	ADDQ $64, DI; \
	SUBQ $8, CX; \
	JNZ loop; \
	ADDPD X1, X0; \
	ADDPD X3, X2; \
	ADDPD X5, X4; \
	ADDPD X7, X6; \
	ADDPD X2, X0; \
	ADDPD X6, X4; \
	MOVHLPS X0, X1; \
	MOVHLPS X4, X5; \
	ADDSD X1, X0; \
	ADDSD X5, X4

TEXT ·packedCosineSSE2(SB), NOSPLIT, $0-64
	MOVQ data_base+0(FP), SI
	MOVQ query_base+24(FP), DI
	MOVQ query_len+32(FP), CX
	ROW_SSE2
	MOVSD X0, dot+48(FP)
	MOVSD X4, norm2+56(FP)
	RET

// Each widened register feeds two independent dot products. Match
// vectorDotAVX2's four accumulators, FMA and horizontal reduction tree.
#define ROW_AVX2 \
	VXORPD Y0, Y0, Y0; \
	VXORPD Y1, Y1, Y1; \
	VXORPD Y2, Y2, Y2; \
	VXORPD Y3, Y3, Y3; \
	VXORPD Y4, Y4, Y4; \
	VXORPD Y5, Y5, Y5; \
	VXORPD Y6, Y6, Y6; \
	VXORPD Y7, Y7, Y7; \
loop: \
	VCVTPS2PD (SI), Y8; \
	VCVTPS2PD 16(SI), Y9; \
	VCVTPS2PD 32(SI), Y10; \
	VCVTPS2PD 48(SI), Y11; \
	VFMADD231PD (DI), Y8, Y0; \
	VFMADD231PD 32(DI), Y9, Y1; \
	VFMADD231PD 64(DI), Y10, Y2; \
	VFMADD231PD 96(DI), Y11, Y3; \
	VFMADD231PD Y8, Y8, Y4; \
	VFMADD231PD Y9, Y9, Y5; \
	VFMADD231PD Y10, Y10, Y6; \
	VFMADD231PD Y11, Y11, Y7; \
	ADDQ $64, SI; \
	ADDQ $128, DI; \
	SUBQ $16, CX; \
	JNZ loop; \
	VADDPD Y1, Y0, Y0; \
	VADDPD Y3, Y2, Y2; \
	VADDPD Y5, Y4, Y4; \
	VADDPD Y7, Y6, Y6; \
	VADDPD Y2, Y0, Y0; \
	VADDPD Y6, Y4, Y4; \
	VEXTRACTF128 $1, Y0, X1; \
	VEXTRACTF128 $1, Y4, X5; \
	VADDPD X1, X0, X0; \
	VADDPD X5, X4, X4; \
	VUNPCKHPD X0, X0, X1; \
	VUNPCKHPD X4, X4, X5; \
	VADDSD X1, X0, X0; \
	VADDSD X5, X4, X4

TEXT ·packedCosineAVX2(SB), NOSPLIT, $0-64
	MOVQ data_base+0(FP), SI
	MOVQ query_base+24(FP), DI
	MOVQ query_len+32(FP), CX
	ROW_AVX2
	VMOVSD X0, dot+48(FP)
	VMOVSD X4, norm2+56(FP)
	VZEROUPPER
	RET

// Each 24-byte slice header supplies only the row pointer. The caller
// has already checked its width. Restore DI and CX for each reduction.
#define BATCH(kernel, store) \
row: \
	MOVQ (R8), SI; \
	MOVQ R10, DI; \
	MOVQ R11, CX; \
	kernel; \
	store X0, PackedCosineSums_Dot(R12); \
	store X4, PackedCosineSums_Norm2(R12); \
	ADDQ $24, R8; \
	ADDQ $PackedCosineSums__size, R12; \
	DECQ R9; \
	JNZ row

TEXT ·packedCosineBatchSSE2(SB), NOSPLIT, $0-72
	MOVQ data_base+0(FP), R8
	MOVQ data_len+8(FP), R9
	MOVQ query_base+24(FP), R10
	MOVQ query_len+32(FP), R11
	MOVQ out_base+48(FP), R12
	BATCH(ROW_SSE2, MOVSD)
	RET

TEXT ·packedCosineBatchAVX2(SB), NOSPLIT, $0-72
	MOVQ data_base+0(FP), R8
	MOVQ data_len+8(FP), R9
	MOVQ query_base+24(FP), R10
	MOVQ query_len+32(FP), R11
	MOVQ out_base+48(FP), R12
	BATCH(ROW_AVX2, VMOVSD)
	VZEROUPPER
	RET
