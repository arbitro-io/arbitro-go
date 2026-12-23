package arbitro

import (
	"encoding/binary"
	"math"
)

// What the messages of a workflow say. The other clients read and write the
// same bytes; all numbers are little endian.

// compensationBit is set in the step of a task that undoes that step.
const compensationBit uint16 = 0x8000

// workflowTask is one attempt at one step of one instance:
// [id_len u16][id][step u16][attempt u8][context].
type workflowTask struct {
	instance string
	step     uint16 // with compensationBit when it undoes the step
	attempt  uint8
	context  []byte
}

// index is the step it is about, done or undone.
func (t workflowTask) index() uint16 { return t.step &^ compensationBit }

func (t workflowTask) undoes() bool { return t.step&compensationBit != 0 }

func (t workflowTask) encode() []byte { return append(t.head(len(t.context)), t.context...) }

// deadLetter is the task as it was, with [len u32][why] before the context.
func (t workflowTask) deadLetter(why string) []byte {
	buf := t.head(4 + len(why) + len(t.context))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(why)))
	return append(append(buf, why...), t.context...)
}

func (t workflowTask) head(rest int) []byte {
	buf := make([]byte, 0, 2+len(t.instance)+3+rest)
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(t.instance)))
	buf = append(buf, t.instance...)
	buf = binary.LittleEndian.AppendUint16(buf, t.step)
	return append(buf, t.attempt)
}

func decodeTask(b []byte) (t workflowTask, ok bool) {
	if len(b) < 2 {
		return t, false
	}
	idLen, rest := int(binary.LittleEndian.Uint16(b)), b[2:]
	if len(rest) < idLen+3 {
		return t, false
	}
	id, rest := rest[:idLen], rest[idLen:]
	return workflowTask{
		instance: string(id),
		step:     binary.LittleEndian.Uint16(rest),
		attempt:  rest[2],
		context:  rest[3:],
	}, true
}

// anyStep is the step of a timeout that names none.
const anyStep uint16 = math.MaxUint16

// timeoutDue says which wait a timeout ends, and how much of it is left when it
// arrives: [step u16][park u64][left_ms u64].
type timeoutDue struct {
	step   uint16
	park   uint64 // seq of the park; 0: whichever parks step
	leftMs uint64
}

func (d timeoutDue) ends(p *parked) bool {
	return (d.step == anyStep || d.step == p.step) && (d.park == 0 || d.park == p.seq)
}

func (d timeoutDue) encode() []byte {
	buf := binary.LittleEndian.AppendUint16(make([]byte, 0, 18), d.step)
	buf = binary.LittleEndian.AppendUint64(buf, d.park)
	return binary.LittleEndian.AppendUint64(buf, d.leftMs)
}

func decodeDue(b []byte) (d timeoutDue, ok bool) {
	switch {
	case len(b) == 0: // up to version 0.8 of the clients a timeout said nothing
		return timeoutDue{step: anyStep}, true
	case len(b) < 18:
		return d, false
	}
	return timeoutDue{
		step:   binary.LittleEndian.Uint16(b),
		park:   binary.LittleEndian.Uint64(b[2:]),
		leftMs: binary.LittleEndian.Uint64(b[10:]),
	}, true
}

// parked is an instance that waits.
type parked struct {
	seq      uint64 // of the message that parked it: tells this wait from any other
	step     uint16
	state    []byte
	context  []byte
	failures uint8 // how often its handler has failed here
}

// encodePark writes [step u16][state_len u32][state][context].
func encodePark(step uint16, state, context []byte) []byte {
	buf := binary.LittleEndian.AppendUint16(make([]byte, 0, 6+len(state)+len(context)), step)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(state)))
	return append(append(buf, state...), context...)
}

func decodePark(seq uint64, b []byte) (*parked, bool) {
	if len(b) < 6 {
		return nil, false
	}
	stateLen, rest := uint64(binary.LittleEndian.Uint32(b[2:])), b[6:]
	if uint64(len(rest)) < stateLen {
		return nil, false
	}
	return &parked{
		seq:     seq,
		step:    binary.LittleEndian.Uint16(b),
		state:   rest[:stateLen:stateLen],
		context: rest[stateLen:],
	}, true
}
