#include "textflag.h"

// Check exponents as integers so the test also catches signaling NaNs.
// X7/Y7 holds 0x7f800000 in each lane. The mask in X6/Y6 collects failures.
#define CHECK4(off) \
	MOVUPS off(SI), X0; \
	PAND X7, X0; \
	PCMPEQL X7, X0; \
	POR X0, X6

TEXT ·validatePackedSSE2(SB), NOSPLIT, $0-28
	MOVQ data_base+0(FP), SI
	MOVQ data_len+8(FP), CX
	PCMPEQL X7, X7
	PSLLL $24, X7
	PSRLL $1, X7
	PXOR X6, X6
loop:
	CHECK4(0)
	CHECK4(16)
	CHECK4(32)
	CHECK4(48)
	ADDQ $64, SI
	SUBQ $64, CX
	JNZ loop
	PMOVMSKB X6, AX
	MOVL AX, ret+24(FP)
	RET

#define INIT_CHECK \
	VPCMPEQD Y7, Y7, Y7; \
	VPSLLD $24, Y7, Y7; \
	VPSRLD $1, Y7, Y7; \
	VPXOR Y6, Y6, Y6

#define CHECK16 \
	VPAND (SI), Y7, Y4; \
	VPAND 32(SI), Y7, Y5; \
	VPCMPEQD Y7, Y4, Y4; \
	VPCMPEQD Y7, Y5, Y5; \
	VPOR Y4, Y5, Y4; \
	VPOR Y4, Y6, Y6

TEXT ·validatePackedAVX2(SB), NOSPLIT, $0-28
	MOVQ data_base+0(FP), SI
	MOVQ data_len+8(FP), CX
	INIT_CHECK
loop:
	CHECK16
	ADDQ $64, SI
	SUBQ $64, CX
	JNZ loop
	VPMOVMSKB Y6, AX
	VZEROUPPER
	MOVL AX, ret+24(FP)
	RET

// Each CVTPS2PD memory operand reads exactly two float32 values.
TEXT ·widenPackedSSE2(SB), NOSPLIT, $0-48
	MOVQ dst_base+0(FP), DI
	MOVQ data_base+24(FP), SI
	MOVQ data_len+32(FP), CX
loop:
	CVTPS2PD (SI), X0
	CVTPS2PD 8(SI), X1
	CVTPS2PD 16(SI), X2
	CVTPS2PD 24(SI), X3
	MOVUPD X0, (DI)
	MOVUPD X1, 16(DI)
	MOVUPD X2, 32(DI)
	MOVUPD X3, 48(DI)
	ADDQ $32, SI
	ADDQ $64, DI
	SUBQ $32, CX
	JNZ loop
	RET

#define WIDEN16 \
	VCVTPS2PD (SI), Y0; \
	VCVTPS2PD 16(SI), Y1; \
	VCVTPS2PD 32(SI), Y2; \
	VCVTPS2PD 48(SI), Y3; \
	VMOVUPD Y0, (DI); \
	VMOVUPD Y1, 32(DI); \
	VMOVUPD Y2, 64(DI); \
	VMOVUPD Y3, 96(DI)

TEXT ·widenPackedAVX2(SB), NOSPLIT, $0-48
	MOVQ dst_base+0(FP), DI
	MOVQ data_base+24(FP), SI
	MOVQ data_len+32(FP), CX
loop:
	WIDEN16
	ADDQ $64, SI
	ADDQ $128, DI
	SUBQ $64, CX
	JNZ loop
	VZEROUPPER
	RET

// A direct scan validates and widens in one pass over the source.
TEXT ·decodePackedAVX2(SB), NOSPLIT, $0-52
	MOVQ dst_base+0(FP), DI
	MOVQ data_base+24(FP), SI
	MOVQ data_len+32(FP), CX
	INIT_CHECK
loop:
	CHECK16
	WIDEN16
	ADDQ $64, SI
	ADDQ $128, DI
	SUBQ $64, CX
	JNZ loop
	VPMOVMSKB Y6, AX
	VZEROUPPER
	MOVL AX, ret+48(FP)
	RET
