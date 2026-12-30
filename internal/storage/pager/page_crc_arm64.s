//go:build arm64 && gc && !purego

#include "textflag.h"

// Four independent CRC32C streams overlap the instruction latency of a
// single accumulator. Each pointer advances by 16 bytes at a time.
#define LOAD_GROUP \
	LDP.P 16(R0), (R8, R9); \
	LDP.P 16(R1), (R10, R11); \
	LDP.P 16(R2), (R12, R13); \
	LDP.P 16(R3), (R14, R15)

#define UPDATE_GROUP \
	CRC32CX R8, R4; \
	CRC32CX R10, R5; \
	CRC32CX R12, R6; \
	CRC32CX R14, R7; \
	CRC32CX R9, R4; \
	CRC32CX R11, R5; \
	CRC32CX R13, R6; \
	CRC32CX R15, R7

// func verifyFourPageCRCs(data *byte, pageSize int) bool
TEXT ·verifyFourPageCRCs(SB), NOSPLIT|NOFRAME, $0-17
	MOVD data+0(FP), R0
	MOVD pageSize+8(FP), R16
	ADD R16, R0, R1
	ADD R16, R1, R2
	ADD R16, R2, R3

	MOVD $-1, R4
	MOVD $-1, R5
	MOVD $-1, R6
	MOVD $-1, R7
	LOAD_GROUP
	UPDATE_GROUP

	// Bytes 16..19 hold the stored CRC, treated as zeros by ComputePageCRC.
	LOAD_GROUP
	MVNW R8, R19
	MVNW R10, R20
	MVNW R12, R21
	MVNW R14, R22
	AND $0xffffffff00000000, R8
	AND $0xffffffff00000000, R10
	AND $0xffffffff00000000, R12
	AND $0xffffffff00000000, R14
	UPDATE_GROUP
	SUB $32, R16

loop:
	LOAD_GROUP
	UPDATE_GROUP
	SUBS $16, R16
	BNE loop

	EORW R4, R19
	EORW R5, R20
	EORW R6, R21
	EORW R7, R22
	ORRW R19, R20
	ORRW R21, R22
	ORRW R20, R22
	CMPW $0, R22
	CSET EQ, R0
	MOVB R0, ret+16(FP)
	RET
