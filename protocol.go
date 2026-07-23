package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/tarm/serial"
)

const (
	devTSTAT = uint16(0x2001)
	devSAM   = uint16(0x9201)
)

var responseTimeout = 1200
var responseRetries = 0

const (
	busQuietFailureThreshold = 5
	busQuietFailureWindow    = 5 * time.Second
	busQuietCleanWindow      = 30 * time.Second
	busQuietTimeoutThreshold = 2
	busQuietTimeoutWindow    = 60 * time.Second
	busIdleBeforeTx          = 50 * time.Millisecond
	busIdleMaxWait           = 250 * time.Millisecond
	busTxJitterMax           = 75 * time.Millisecond
	busSlowStartWindow       = 60 * time.Second
	busSlowStartMinSpacing   = 15 * time.Second
)

type snoopCallback func(*InfinityFrame)

type InfinityProtocolRawRequest struct {
	data *[]byte
}

type InfinityProtocolSnoop struct {
	srcMin uint16
	srcMax uint16
	cb     snoopCallback
}

type protocolStats struct {
	rcvs   int64 // candidate frames received
	frerrs int64 // framing errors
	frames int64 // valid frames received
	fself  int64 // frames addressed to me
	fother int64 // frames addressed to others
	fsnoop int64 // frames addressed to others, snooped

	sresp int64 // response msgs ordered
	srd   int64 // action (originated) msgs ordered
	srdt  int64 // action (originated) msgs ordered
	swr   int64 // action (originated) msgs ordered

	aact    int64 // actions originated
	aretr   int64 // actions retransmitted
	aother  int64 // something other than expected response when resp expected
	aok1    int64 // actions processed OK w/o retrans
	aokN    int64 // actions processed OK a retrans
	aokms   int64 // total milliseconds of elapsed time for successful transactions (aok1 + aokN)
	afail   int64 // actions failed
	afailms int64 // total milliseconds of elapsed time for failed transactions (afail)
}

type InfinityProtocol struct {
	device     string
	port       *serial.Port
	responseCh chan *InfinityFrame
	actionCh   chan *Action
	snoops     []InfinityProtocolSnoop
	statTime   int64 // time stats cleared (unix ms
	stats      *protocolStats

	busQuietMu         sync.Mutex
	busQuietFailures   []time.Time
	busQuietTimeouts   []time.Time
	busQuietUntil      time.Time
	busQuietLogged     bool
	busQuietReason     string
	busSlowStartUntil  time.Time
	busSlowStartLastTx time.Time
	lastRx             time.Time
}

func fixedASCII(s string, size int) []byte {
	b := make([]byte, size)
	copy(b, []byte(s))
	return b
}

func samDeviceInfoResponse(dst uint16) *InfinityFrame {
	data := make([]byte, 0, 123)
	data = append(data, 0x00, 0x01, 0x04)
	data = append(data, fixedASCII("INFINITIVE SAM", 48)...)
	data = append(data, fixedASCII("INFNTV-2026", 16)...)
	data = append(data, fixedASCII("SYSTXCCSAM01", 24)...)
	data = append(data, fixedASCII("INF000000001", 32)...)

	return &InfinityFrame{
		src:  devSAM,
		dst:  dst,
		op:   opRESPONSE,
		data: data,
	}
}

func samEmptyTableResponse(dst uint16, table []byte) *InfinityFrame {
	data := make([]byte, 0, 10)
	data = append(data, table...)
	data = append(data, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00)

	return &InfinityFrame{
		src:  devSAM,
		dst:  dst,
		op:   opRESPONSE,
		data: data,
	}
}

type Action struct {
	requestFrame  *InfinityFrame
	responseFrame *InfinityFrame
	ok            bool
	ch            chan bool
}

var readTimeout = time.Second * 5

func validFrameOp(op uint8) bool {
	return op == opRESPONSE || op == opREAD || op == opWRITE || op == opERROR
}

func plausibleFrameStart(buf []byte) bool {
	if len(buf) < 8 {
		return false
	}

	// Current Infinity frames have two reserved zero bytes before the opcode.
	// Checking them avoids treating arbitrary payload bytes as frame headers
	// while resynchronizing after a corrupted serial read.
	if buf[5] != 0 || buf[6] != 0 || !validFrameOp(buf[7]) {
		return false
	}

	dst := binary.BigEndian.Uint16(buf[0:2])
	src := binary.BigEndian.Uint16(buf[2:4])
	return dst != 0 && src != 0
}

func nextPlausibleFrameStart(buf []byte) int {
	for i := 1; i+8 <= len(buf); i++ {
		if plausibleFrameStart(buf[i:]) {
			return i
		}
	}
	return len(buf)
}

func (p *InfinityProtocol) openSerial() error {
	log.Printf("opening serial interface: %s", p.device)
	if p.port != nil {
		p.port.Close()
	}

	c := &serial.Config{Name: p.device, Baud: 38400, ReadTimeout: readTimeout}
	var err error
	p.port, err = serial.OpenPort(c)
	if err != nil {
		return err
	}

	return nil
}

func (p *InfinityProtocol) Open() error {
	err := p.openSerial()
	if err != nil {
		return err
	}

	p.responseCh = make(chan *InfinityFrame, 32)
	p.actionCh = make(chan *Action)

	p.stats = new(protocolStats)

	go p.reader()
	go p.broker()

	return nil
}

func (p *InfinityProtocol) recordDecodeFailure() {
	now := time.Now()
	cutoff := now.Add(-busQuietFailureWindow)

	p.busQuietMu.Lock()
	defer p.busQuietMu.Unlock()

	if now.Before(p.busQuietUntil) {
		p.busQuietUntil = now.Add(busQuietCleanWindow)
		p.busQuietLogged = false
		busCapture.LogEvent("bus_quiet_extend", "decode failure while quiet", p.busQuietReason, p.busQuietUntil, 0, 0)
		return
	}

	kept := p.busQuietFailures[:0]
	for _, t := range p.busQuietFailures {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	p.busQuietFailures = append(kept, now)

	if len(p.busQuietFailures) >= busQuietFailureThreshold {
		p.enterBusQuietLocked("decode failures", now.Add(busQuietCleanWindow), len(p.busQuietFailures))
	}
}

func (p *InfinityProtocol) recordActionTimeout() {
	now := time.Now()
	cutoff := now.Add(-busQuietTimeoutWindow)

	p.busQuietMu.Lock()
	defer p.busQuietMu.Unlock()

	kept := p.busQuietTimeouts[:0]
	for _, t := range p.busQuietTimeouts {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	p.busQuietTimeouts = append(kept, now)

	// Action timeouts no longer trigger bus quiet mode. With the Touch
	// heartbeat-polling the SAM, occasional timeouts are ordinary congestion;
	// going quiet insta-fails every queued action (including user-initiated
	// writes) and suppressing our replies makes the Touch retry harder.
	// Quiet mode remains for decode failures, which indicate genuine
	// bus/adapter corruption.
}

func (p *InfinityProtocol) enterBusQuietLocked(reason string, until time.Time, count int) {
	now := time.Now()
	wasQuiet := now.Before(p.busQuietUntil)
	if until.After(p.busQuietUntil) {
		p.busQuietUntil = until
	}
	p.busQuietReason = reason
	p.busQuietLogged = false

	if wasQuiet {
		busCapture.LogEvent("bus_quiet_extend", "bus quiet mode extended", reason, p.busQuietUntil, count, 0)
		return
	}

	log.Warnf("entering bus quiet mode after %d %s; suppressing Infinitive/SAM traffic until %s after a clean bus",
		count, reason, busQuietCleanWindow)
	busCapture.LogEvent("bus_quiet_enter", "suppressing Infinitive/SAM traffic", reason, p.busQuietUntil, count, 0)
}

func (p *InfinityProtocol) busQuietActive() bool {
	active, _, _ := p.busQuietState()
	return active
}

func (p *InfinityProtocol) busQuietState() (bool, time.Time, string) {
	now := time.Now()

	p.busQuietMu.Lock()
	defer p.busQuietMu.Unlock()

	if now.Before(p.busQuietUntil) {
		return true, p.busQuietUntil, p.busQuietReason
	}

	if !p.busQuietUntil.IsZero() && !p.busQuietLogged {
		reason := p.busQuietReason
		p.busSlowStartUntil = now.Add(busSlowStartWindow)
		p.busSlowStartLastTx = time.Time{}
		log.Infof("leaving bus quiet mode after %s without decode failures; slow-starting Infinitive traffic for %s",
			busQuietCleanWindow, busSlowStartWindow)
		busCapture.LogEvent("bus_quiet_exit", "bus clean window elapsed; entering slow start", reason, p.busSlowStartUntil, 0, 0)
		p.busQuietLogged = true
		p.busQuietFailures = nil
		p.busQuietTimeouts = nil
		p.busQuietReason = ""
	}
	return false, time.Time{}, ""
}

func (p *InfinityProtocol) busSlowStartDelay() time.Duration {
	now := time.Now()

	p.busQuietMu.Lock()
	defer p.busQuietMu.Unlock()

	if p.busSlowStartUntil.IsZero() || now.After(p.busSlowStartUntil) {
		p.busSlowStartUntil = time.Time{}
		p.busSlowStartLastTx = time.Time{}
		return 0
	}

	if p.busSlowStartLastTx.IsZero() {
		p.busSlowStartLastTx = now
		return 0
	}

	next := p.busSlowStartLastTx.Add(busSlowStartMinSpacing)
	if now.Before(next) {
		return next.Sub(now)
	}

	p.busSlowStartLastTx = now
	return 0
}

func (p *InfinityProtocol) recentDecodeFailure() bool {
	now := time.Now()
	cutoff := now.Add(-busQuietCleanWindow)

	p.busQuietMu.Lock()
	defer p.busQuietMu.Unlock()

	for _, t := range p.busQuietFailures {
		if t.After(cutoff) {
			return true
		}
	}
	return false
}

func (p *InfinityProtocol) recordRxActivity() {
	now := time.Now()

	p.busQuietMu.Lock()
	p.lastRx = now
	p.busQuietMu.Unlock()
}

func (p *InfinityProtocol) waitForBusIdle() (bool, time.Duration) {
	deadline := time.Now().Add(busIdleMaxWait)

	for {
		p.busQuietMu.Lock()
		lastRx := p.lastRx
		p.busQuietMu.Unlock()

		if lastRx.IsZero() {
			return true, 0
		}

		idle := time.Since(lastRx)
		if idle >= busIdleBeforeTx {
			return true, idle
		}

		if time.Now().After(deadline) {
			return false, idle
		}

		sleepFor := busIdleBeforeTx - idle
		if sleepFor > 10*time.Millisecond {
			sleepFor = 10 * time.Millisecond
		}
		time.Sleep(sleepFor)
	}
}

func (p *InfinityProtocol) handleFrame(frame *InfinityFrame) *InfinityFrame {
	// log.Printf("read frame: %s", frame)
	RLogger.Log(frame)

	switch frame.op {
	case opREAD:
		if frame.dst == devSAM {
			p.stats.fself++
			if bytes.Equal(frame.data, []byte{0x00, 0x01, 0x04}) {
				markTouchThermostatDetected()
				log.Infof("SAM discovery: %04x read 000104, responding with Infinitive SAM identity", frame.src)
				return samDeviceInfoResponse(frame.src)
			}
			if bytes.Equal(frame.data, []byte{0x00, 0x03, 0x0d}) {
				markTouchThermostatDetected()
				log.Infof("SAM discovery: %04x read 00030d, responding with empty SAM table", frame.src)
				return samEmptyTableResponse(frame.src, frame.data)
			}
			if len(frame.data) == 3 {
				log.Infof("SAM discovery: %04x read unsupported SAM table %02x%02x%02x", frame.src, frame.data[0], frame.data[1], frame.data[2])
			} else {
				log.Infof("SAM discovery: %04x read unsupported SAM payload %x", frame.src, frame.data)
			}
		} else {
			p.stats.fother++
		}
	case opRESPONSE:
		if frame.dst == devSAM {
			p.stats.fself++
			p.responseCh <- frame
		} else {
			p.stats.fother++
		}

		if len(frame.data) > 3 {
			for _, s := range p.snoops {
				if frame.src >= s.srcMin && frame.src <= s.srcMax {
					s.cb(frame)
				}
			}
		}
	case opWRITE:
		if len(frame.data) > 3 {
			for _, s := range p.snoops {
				if frame.src >= s.srcMin && frame.src <= s.srcMax {
					s.cb(frame)
				}
			}
		}

		if frame.src == devTSTAT && frame.dst == devSAM {
			p.stats.fself++
			return writeAck
		} else {
			p.stats.fother++
		}
	}

	return nil
}

func (p *InfinityProtocol) reader() {
	defer panic("exiting InfinityProtocol reader, this should never happen")

	msg := []byte{}
	buf := make([]byte, 1024)

	for {
		if p.port == nil {
			msg = []byte{}
			p.openSerial()
		}

		n, err := p.port.Read(buf)
		if n == 0 || err != nil {
			log.Printf("error reading from serial port: %s", err.Error())
			if p.port != nil {
				p.port.Close()
			}
			p.port = nil
			continue
		}

		p.stats.rcvs++
		p.recordRxActivity()

		// log.Printf("%q", buf[:n])
		busCapture.LogRaw("rx_raw", buf[:n], "serial read")
		msg = append(msg, buf[:n]...)
		// log.Printf("buf len is: %v", len(msg))

		for {
			if len(msg) < 10 {
				break
			}
			if !plausibleFrameStart(msg) {
				skip := nextPlausibleFrameStart(msg)
				if skip == len(msg) {
					if log.IsLevelEnabled(log.DebugLevel) {
						log.Debugf("serial parser resync: dropping %d bytes without plausible frame header: %s", skip, hex.EncodeToString(msg))
					}
					msg = msg[:0]
				} else {
					if log.IsLevelEnabled(log.DebugLevel) {
						log.Debugf("serial parser resync: skipping %d bytes before plausible frame header", skip)
					}
					msg = msg[:copy(msg, msg[skip:])]
				}
				continue
			}
			l := int(msg[4]) + 10
			if len(msg) < l {
				break
			}
			buf := msg[:l]

			frame := &InfinityFrame{}
			if frame.decode(buf) {
				busCapture.LogFrame("rx", buf, frame, true, "")
				p.stats.frames++
				response := p.handleFrame(frame)
				if response != nil {
					// Solicited responses (SAM identity/table reads addressed
					// to us) are sent even in bus quiet mode: the Touch
					// heartbeat-polls its SAM every ~5s, and going silent
					// makes it retry 3x — more bus load than just answering.
					p.stats.sresp++
					p.sendFrame(response.encode())
				}
				// Intentionally didn't do msg = msg[l:] to avoid potential
				// memory leak.  Not sure if it makes a difference...
				msg = msg[:copy(msg, msg[l:])]
			} else {
				busCapture.LogFrame("rx", buf, nil, false, "decode failed")
				p.stats.frerrs++
				p.recordDecodeFailure()
				if log.IsLevelEnabled(log.DebugLevel) {
					log.Debugf("serial frame decode failed: len=%d raw=%s", len(buf), hex.EncodeToString(buf))
				}
				// Corrupt message, move ahead one byte and continue parsing
				skip := nextPlausibleFrameStart(msg)
				if skip == 0 {
					skip = 1
				}
				msg = msg[:copy(msg, msg[skip:])]
			}
		}
	}
}

func (p *InfinityProtocol) broker() {
	defer panic("exiting InfinityProtocol broker, this should never happen")

	for {
		// log.Debug("entering action select")
		select {
		case action := <-p.actionCh:
			p.performAction(action)
		case <-p.responseCh:
			log.Warn("dropping unexpected response")
		}
	}
}

func (p *InfinityProtocol) performAction(action *Action) {
	// log.Infof("encoded frame: %s", action.requestFrame)
	encodedFrame := action.requestFrame.encode()

	p.stats.aact++
	stime := time.Now()
	seq := commandLog.NextSeq()

	for attempt := 0; ; attempt++ {
		if active, until, reason := p.busQuietState(); active {
			commandLog.Log("timeout", seq, attempt, action.requestFrame, nil, nil, time.Since(stime),
				fmt.Sprintf("bus quiet mode active: %s until %s", reason, until.Format(time.RFC3339Nano)))
			goto timedOut
		}
		commandLog.Log("tx", seq, attempt, action.requestFrame, encodedFrame, nil, time.Since(stime), "")
		if !p.sendActionFrame(encodedFrame) {
			commandLog.Log("timeout", seq, attempt, action.requestFrame, nil, nil, time.Since(stime), "transmit suppressed")
			goto timedOut
		}
		timer := time.NewTimer(time.Millisecond * time.Duration(responseTimeout))

		for {
			select {
			case res := <-p.responseCh:
				// at this point we just know it's an opRRESPONSE but could be to someone else
				// or to us from a different thread
				if res.src != action.requestFrame.dst {
					p.stats.aother++
					commandLog.Log("ignore", seq, attempt, action.requestFrame, nil, res, time.Since(stime), "unexpected response source")
					continue
				}

				// if it was a READ, the table must match; if it was a WRITE the resp len must be 1 and the resp must be 00
				if action.requestFrame.op == opREAD {
					// check for a write resp coming in for a read req, can happen if the write resp was delayed and we timed out waiting for it
					if len(res.data) < 3 {
						p.stats.aother++
						commandLog.Log("ignore", seq, attempt, action.requestFrame, nil, res, time.Since(stime), "short read response")
						continue
					}

					reqTable := action.requestFrame.data[0:3]
					resTable := res.data[0:3]

					if !bytes.Equal(reqTable, resTable) {
						p.stats.aother++
						commandLog.Log("ignore", seq, attempt, action.requestFrame, nil, res, time.Since(stime), "response table mismatch")
						continue
					}
				} else if action.requestFrame.op == opWRITE {
					if res.dataLen != 1 || !bytes.Equal(res.data[0:1], []byte{00}) {
						p.stats.aother++
						commandLog.Log("ignore", seq, attempt, action.requestFrame, nil, res, time.Since(stime), "write response was not ack")
						continue
					}
				}

				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				if attempt == 0 {
					p.stats.aok1++
				} else {
					p.stats.aokN++
				}
				p.stats.aokms = p.stats.aokms + time.Since(stime).Milliseconds()

				action.responseFrame = res
				commandLog.Log("ok", seq, attempt, action.requestFrame, nil, res, time.Since(stime), "")
				// log.Printf("got response!")
				action.ok = true
				action.ch <- true
				// log.Printf("sent action!")
				return
			case <-timer.C:
				if attempt >= responseRetries {
					commandLog.Log("timeout", seq, attempt, action.requestFrame, nil, nil, time.Since(stime), "no matching response")
					p.recordActionTimeout()
					goto timedOut
				}
				if p.busQuietActive() || p.recentDecodeFailure() {
					commandLog.Log("timeout", seq, attempt, action.requestFrame, nil, nil, time.Since(stime), "retry suppressed by bus health")
					p.recordActionTimeout()
					goto timedOut
				}
				log.Debug("timeout waiting for response, retransmitting frame")
				commandLog.Log("retry", seq, attempt+1, action.requestFrame, encodedFrame, nil, time.Since(stime), "timeout waiting for response")
				p.stats.aretr++
				goto retry
			}
		}
	retry:
	}

timedOut:
	log.Printf("action timed out")
	p.stats.afailms = p.stats.afailms + time.Since(stime).Milliseconds()
	p.stats.afail++
	action.ch <- false
}

func (p *InfinityProtocol) send(dst uint16, op uint8, requestData []byte, response interface{}) bool {
	f := InfinityFrame{src: devSAM, dst: dst, op: op, data: requestData}
	act := &Action{requestFrame: &f, ch: make(chan bool)}

	// Send action to action handling goroutine
	p.actionCh <- act
	// Wait for response
	ok := <-act.ch

	if ok && op == opREAD && act.responseFrame != nil && act.responseFrame.data != nil && len(act.responseFrame.data) > 6 {
		raw, ok := response.(InfinityProtocolRawRequest)
		reginfosz := 6
		if act.responseFrame.data[1] == 0x3d {
			// register 3dXX seemingly has a 4-byte reg header not 6
			reginfosz = 4
		}
		if ok {
			// log.Printf(">>>> handling a RawRequest")
			*raw.data = append(*raw.data, act.responseFrame.data[reginfosz:]...)
			// log.Printf("raw data length is: %d", len(*raw.data))
		} else {
			// log.Printf("%+v", act.responseFrame.data)
			r := bytes.NewReader(act.responseFrame.data[reginfosz:])
			e := binary.Read(r, binary.BigEndian, response)
			if e != nil {
				log.Errorf("p.send Read failed from %d bytes: %v", len(act.responseFrame.data[reginfosz:]), e)
			}
			// log.Printf("YAH %+v", response)
		}
	}

	return ok
}

func (p *InfinityProtocol) Write(dst uint16, table []byte, addr []byte, params interface{}) bool {
	buf := new(bytes.Buffer)
	buf.Write(table[:])
	buf.Write(addr[:])
	binary.Write(buf, binary.BigEndian, params)

	p.stats.swr++
	return p.send(dst, opWRITE, buf.Bytes(), nil)
}

// Update a non-zoned table
func (p *InfinityProtocol) WriteTable(dst uint16, table InfinityTable, flags uint16) bool {
	addr := table.addr()
	fl := []byte{0x00, uint8(flags >> 8), uint8(flags)}
	return p.Write(dst, addr[:], fl, table)
}

// Update a table, specifying the zone index number (0 = Zone 1, 1 = Zone 2, etc).
func (p *InfinityProtocol) WriteTableZ(dst uint16, table InfinityTable, zflag uint8, flags uint16) bool {
	addr := table.addr()
	fl := []byte{zflag, uint8(flags >> 8), uint8(flags)}
	return p.Write(dst, addr[:], fl, table)
}

func (p *InfinityProtocol) Read(dst uint16, addr InfinityTableAddr, params interface{}) bool {
	p.stats.srd++
	return p.send(dst, opREAD, addr[:], params)
}

func (p *InfinityProtocol) ReadRawFrameData(dst uint16, addr InfinityTableAddr) ([]byte, bool) {
	return p.ReadRawPayload(dst, addr[:])
}

func (p *InfinityProtocol) ReadRawPayload(dst uint16, payload []byte) ([]byte, bool) {
	f := InfinityFrame{src: devSAM, dst: dst, op: opREAD, data: payload}
	act := &Action{requestFrame: &f, ch: make(chan bool)}

	p.actionCh <- act
	ok := <-act.ch
	if !ok || act.responseFrame == nil || act.responseFrame.data == nil {
		return nil, false
	}
	data := make([]byte, len(act.responseFrame.data))
	copy(data, act.responseFrame.data)
	return data, true
}

func (p *InfinityProtocol) ReadTable(dst uint16, table InfinityTable) bool {
	addr := table.addr()
	p.stats.srdt++
	return p.send(dst, opREAD, addr[:], table)
}

func logBusCapture(direction string, buf []byte, note string) {
	frame := &InfinityFrame{}
	if frame.decode(buf) {
		busCapture.LogFrame(direction, buf, frame, true, note)
	} else {
		busCapture.LogFrame(direction, buf, nil, false, note)
	}
}

func (p *InfinityProtocol) sendFrame(buf []byte) bool {
	if active, until, reason := p.busQuietState(); active {
		logBusCapture("tx_suppressed", buf, fmt.Sprintf("bus quiet mode active: %s until %s", reason, until.Format(time.RFC3339Nano)))
		return false
	}

	logBusCapture("tx", buf, "")

	// Ensure we're not in the middle of reopening the serial port due to an error.
	if p.port == nil {
		return false
	}

	// log.Debugf("transmitting frame: %x", buf)
	_, err := p.port.Write(buf)
	if err != nil {
		logBusCapture("tx", buf, fmt.Sprintf("serial write failed: %s", err.Error()))
		log.Errorf("error writing to serial: %s", err.Error())
		p.port.Close()
		p.port = nil
		return false
	}
	return true
}

func (p *InfinityProtocol) sendActionFrame(buf []byte) bool {
	if active, until, reason := p.busQuietState(); active {
		logBusCapture("tx_suppressed", buf, fmt.Sprintf("bus quiet mode active: %s until %s", reason, until.Format(time.RFC3339Nano)))
		return false
	}

	if delay := p.busSlowStartDelay(); delay > 0 {
		note := fmt.Sprintf("bus slow start suppressed tx: retry_after=%s", delay)
		logBusCapture("tx_suppressed", buf, note)
		busCapture.LogEvent("bus_tx_suppressed", note, "bus slow start", time.Time{}, 0, delay)
		return false
	}

	if ok, idleFor := p.waitForBusIdle(); !ok {
		note := fmt.Sprintf("bus idle guard suppressed tx: idle_for=%s required=%s max_wait=%s", idleFor, busIdleBeforeTx, busIdleMaxWait)
		logBusCapture("tx_suppressed", buf, note)
		busCapture.LogEvent("bus_tx_suppressed", note, "bus not idle", time.Time{}, 0, idleFor)
		return false
	}

	if busTxJitterMax > 0 {
		delay := time.Duration(rand.Int63n(int64(busTxJitterMax)))
		if delay > 0 {
			time.Sleep(delay)
		}
	}

	logBusCapture("tx", buf, "")

	// Ensure we're not in the middle of reopening the serial port due to an error.
	if p.port == nil {
		return false
	}

	// log.Debugf("transmitting frame: %x", buf)
	_, err := p.port.Write(buf)
	if err != nil {
		logBusCapture("tx", buf, fmt.Sprintf("serial write failed: %s", err.Error()))
		log.Errorf("error writing to serial: %s", err.Error())
		p.port.Close()
		p.port = nil
		return false
	}
	return true
}

func (p *InfinityProtocol) snoopResponse(srcMin uint16, srcMax uint16, cb snoopCallback) {
	s := InfinityProtocolSnoop{srcMin: srcMin, srcMax: srcMax, cb: cb}
	p.snoops = append(p.snoops, s)
}

func (p *InfinityProtocol) getStatsString() string {

	ostats := p.stats
	p.stats = new(protocolStats)

	// calculate avgs
	if ostats.aok1 > 0 || ostats.aokN > 0 {
		ostats.aokms = ostats.aokms / (ostats.aok1 + ostats.aokN)
	}

	if ostats.afail > 0 {
		ostats.afailms = ostats.afailms / ostats.afail
	}
	ss := fmt.Sprintf("%+v", ostats)

	return ss
}
