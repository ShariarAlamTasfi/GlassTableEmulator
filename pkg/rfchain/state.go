package rfchain

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
)

// MaxClockSkewMillis bounds cross-shard and replica wall-clock drift.
const MaxClockSkewMillis uint64 = 250

// State is one shard's durable, deterministic RF-Chain ledger.
// All monetary amounts are canonical decimal strings (arbitrary-precision *big.Int).
type State struct {
	Domain          string                   `json:"domain"`
	Clock           uint64                   `json:"clock"`
	Accounts        map[string]string        `json:"accounts"`
	Nonces          map[string]uint64        `json:"nonces"`
	NonceClaims     map[string]string        `json:"nonce_claims"`
	Brokers         map[string]Broker        `json:"brokers"`
	Payments        map[string]PaymentRecord `json:"payments"`
	Funding         map[string]FundingRecord `json:"funding"`
	ImportedFunding map[string]bool          `json:"imported_funding"`
	Outbox          map[string]Obligation    `json:"outbox"`
	Applied         map[string]Event         `json:"applied"`
	CommandHashes   map[string]string        `json:"command_hashes"`
}

type Broker struct {
	ID         string `json:"id"`
	Deposit    string `json:"deposit"`
	Held       string `json:"held"`
	Liquid     string `json:"liquid"`
	Reputation int64  `json:"reputation"`
	Gamma      int64  `json:"gamma_millionths"`
}

type PaymentRecord struct {
	Terms        PaymentTerms `json:"terms"`
	Status       string       `json:"status"`
	Deadline     uint64       `json:"deadline,omitempty"`
	Reason       string       `json:"reason,omitempty"`
	TimeoutTicks uint64       `json:"timeout_ticks,omitempty"`
	ArmedAt      uint64       `json:"armed_at,omitempty"`
}

type FundingRecord struct {
	ID       string `json:"id"`
	BrokerID string `json:"broker_id"`
	Value    string `json:"value"`
	Liquid   string `json:"liquid"`
	Gamma    int64  `json:"gamma_millionths"`
}

type Obligation struct {
	Payment PaymentTerms `json:"payment"`
	Value   string       `json:"value"`
	Acked   bool         `json:"acked"`
}

func NewState(cfg Config, domain string) *State {
	s := &State{
		Domain:          domain,
		Accounts:        map[string]string{},
		Nonces:          map[string]uint64{},
		NonceClaims:     map[string]string{},
		Brokers:         map[string]Broker{},
		Payments:        map[string]PaymentRecord{},
		Funding:         map[string]FundingRecord{},
		ImportedFunding: map[string]bool{},
		Outbox:          map[string]Obligation{},
		Applied:         map[string]Event{},
		CommandHashes:   map[string]string{},
	}

	for acct, bal := range cfg.Genesis[domain] {
		s.Accounts[acct] = bal
	}

	return s
}

func (s *State) Clone() (*State, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}

	var n State
	if err = json.Unmarshal(b, &n); err != nil {
		return nil, err
	}

	return &n, nil
}

func amount(v string) (*big.Int, error) {
	n, ok := new(big.Int).SetString(v, 10)
	if !ok || n.Sign() < 0 || n.String() != v {
		return nil, fmt.Errorf("noncanonical nonnegative amount %q", v)
	}

	return n, nil
}

func positive(v string) (*big.Int, error) {
	n, err := amount(v)
	if err != nil {
		return nil, err
	}

	if n.Sign() == 0 {
		return nil, errors.New("amount must be positive")
	}

	return n, nil
}

func balance(s *State, acct string) (*big.Int, error) {
	v, ok := s.Accounts[acct]
	if !ok {
		return new(big.Int), nil
	}

	return amount(v)
}

func transfer(s *State, from, to, value string) error {
	v, err := positive(value)
	if err != nil {
		return err
	}

	a, err := balance(s, from)
	if err != nil {
		return err
	}

	if a.Cmp(v) < 0 {
		return errors.New("insufficient account funds")
	}

	if from == to {
		return nil
	}

	b, err := balance(s, to)
	if err != nil {
		return err
	}

	s.Accounts[from] = new(big.Int).Sub(a, v).String()
	s.Accounts[to] = new(big.Int).Add(b, v).String()

	return nil
}

func debit(s *State, from, value string) error {
	v, err := positive(value)
	if err != nil {
		return err
	}

	a, err := balance(s, from)
	if err != nil {
		return err
	}

	if a.Cmp(v) < 0 {
		return errors.New("insufficient account funds")
	}

	s.Accounts[from] = new(big.Int).Sub(a, v).String()

	return nil
}

func credit(s *State, to, value string) error {
	v, err := positive(value)
	if err != nil {
		return err
	}

	a, err := balance(s, to)
	if err != nil {
		return err
	}

	s.Accounts[to] = new(big.Int).Add(a, v).String()

	return nil
}

// DepositFor implements eta = min(0.4 + 0.1 * (r/Rmax + gamma), 0.5) using exact big.Int arithmetic.
func DepositFor(liquid string, reputation, maxRep, gamma int64) (string, error) {
	v, err := positive(liquid)
	if err != nil {
		return "", err
	}

	if maxRep <= 0 || reputation < 0 || gamma < 0 || gamma > 1000000 {
		return "", errors.New("invalid collateral parameters")
	}

	den := new(big.Int).Mul(big.NewInt(maxRep), big.NewInt(1000000))
	num := new(big.Int).Mul(big.NewInt(400000), den)
	num.Add(num, new(big.Int).Mul(big.NewInt(100000), new(big.Int).Mul(big.NewInt(reputation), big.NewInt(1000000))))
	num.Add(num, new(big.Int).Mul(big.NewInt(100000), new(big.Int).Mul(big.NewInt(gamma), big.NewInt(maxRep))))

	capVal := new(big.Int).Mul(big.NewInt(500000), den)
	if num.Cmp(capVal) > 0 {
		num = capVal
	}

	div := new(big.Int).Mul(den, big.NewInt(1000000))
	n := new(big.Int).Mul(v, num)
	n.Quo(n, div)

	if n.Sign() == 0 {
		return "", errors.New("collateral rounds to zero")
	}

	return n.String(), nil
}

func home(cfg Config, domain, acct string) bool {
	_, ok := cfg.Genesis[domain][acct]
	return ok
}

func endpointAllowed(cfg Config, domain, acct string) bool {
	if cfg.DynamicSharding && domain != cfg.Manager {
		_, exists := cfg.Committees[domain]
		return exists && cfg.AccountKeys[acct] != ""
	}

	return home(cfg, domain, acct)
}

func validateEndpoints(cfg Config, p PaymentTerms) error {
	if p.ID == "" || p.Source == p.Destination || p.Source == cfg.Manager || p.Destination == cfg.Manager {
		return errors.New("invalid payment route")
	}

	if _, ok := cfg.Committees[p.Source]; !ok {
		return errors.New("unknown source")
	}

	if _, ok := cfg.Committees[p.Destination]; !ok {
		return errors.New("unknown destination")
	}

	for _, a := range []string{p.Sender, p.Recipient} {
		if a == "" || cfg.AccountKeys[a] == "" {
			return errors.New("unregistered payment actor")
		}
	}

	if !endpointAllowed(cfg, p.Source, p.Sender) || !endpointAllowed(cfg, p.Destination, p.Recipient) {
		return errors.New("payment actor is not in the claimed home shard")
	}

	if p.Nonce == ^uint64(0) {
		return errors.New("sender nonce exhausted")
	}

	_, err := positive(p.Value)

	return err
}

func validateTerms(cfg Config, p PaymentTerms) error {
	if err := validateEndpoints(cfg, p); err != nil {
		return err
	}

	if p.Broker == "" || cfg.AccountKeys[p.Broker] == "" {
		return errors.New("unregistered broker actor")
	}

	if !home(cfg, p.Source, p.Broker) || !home(cfg, p.Destination, p.Broker) {
		return errors.New("broker needs funded accounts in both transaction shards")
	}

	if p.Sender == p.Broker || p.Recipient == p.Broker {
		return errors.New("broker cannot also be a payment endpoint")
	}

	return nil
}

func nonceClaim(p PaymentTerms) string {
	return Hash([]any{p.Source, p.Sender, p.Nonce})
}

func fundingClaim(domain, id string) string { return Hash([]string{domain, id}) }
func termsEqual(a, b PaymentTerms) bool     { return a == b }

func usesWallClock(cfg Config) bool {
	return cfg.Consensus == "pbft-v3" || cfg.Consensus == "blockemulator-pbft"
}

func proof(cfg Config, c Command, id, domain, eventType string) (Event, error) {
	var found *Event

	for _, p := range c.Proofs {
		if err := VerifyCertificate(cfg, p); err != nil {
			return Event{}, err
		}

		if p.Entry.Domain == domain && p.Entry.Event.Type == eventType && p.Entry.Event.ID == id {
			if found != nil {
				return Event{}, errors.New("ambiguous proof")
			}

			v := p.Entry.Event
			found = &v
		}
	}

	if found == nil {
		return Event{}, fmt.Errorf("missing %s proof from %s", eventType, domain)
	}

	return *found, nil
}

func boundProof(cfg Config, c Command, p PaymentTerms, domain, eventType string) (Event, error) {
	e, err := proof(cfg, c, p.ID, domain, eventType)
	if err != nil {
		return e, err
	}

	if e.Payment == nil || !termsEqual(*e.Payment, p) {
		return e, errors.New("proof payment binding mismatch")
	}

	return e, nil
}

func sourceTiming(e Event) error {
	if e.TimeoutTicks == 0 {
		return errors.New("source confirmation lacks a positive waiting duration")
	}

	if e.Deadline != 0 && (^uint64(0)-e.Timestamp < e.TimeoutTicks || e.Deadline != e.Timestamp+e.TimeoutTicks) {
		return errors.New("source confirmation has inconsistent absolute deadline")
	}

	return nil
}

func withinSkewBefore(timestamp, target, skew uint64) bool {
	return timestamp >= target || target-timestamp <= skew
}

func armedTimingFor(cfg Config, r PaymentRecord, clock uint64) error {
	if r.TimeoutTicks == 0 || ^uint64(0)-r.ArmedAt < r.TimeoutTicks || r.Deadline != r.ArmedAt+r.TimeoutTicks {
		return errors.New("invalid immutable destination waiting interval")
	}

	if usesWallClock(cfg) {
		if !withinSkewBefore(clock, r.ArmedAt, MaxClockSkewMillis) {
			return errors.New("invalid immutable destination waiting interval")
		}

		return nil
	}

	if clock < r.ArmedAt {
		return errors.New("invalid immutable destination waiting interval")
	}

	return nil
}

func terminalTimingFor(cfg Config, e Event) error {
	if e.TimeoutTicks == 0 || e.Deadline < e.TimeoutTicks {
		return errors.New("terminal proof lacks a valid waiting interval")
	}

	start := e.Deadline - e.TimeoutTicks
	if usesWallClock(cfg) {
		if !withinSkewBefore(e.Timestamp, start, MaxClockSkewMillis) {
			return errors.New("terminal proof predates destination arming")
		}
	} else if e.Timestamp < start {
		return errors.New("terminal proof predates destination arming")
	}

	if e.Type == "paid" {
		if e.Timestamp >= e.Deadline {
			return errors.New("ordinary payment proof is at or after its deadline")
		}

		return nil
	}

	if e.Reason == "timeout" {
		if e.Timestamp < e.Deadline {
			return errors.New("timeout proof predates its deadline")
		}
	} else if e.Timestamp >= e.Deadline {
		return errors.New("non-timeout failure proof is at or after its deadline")
	}

	return nil
}

func existing(s *State, p PaymentTerms) (PaymentRecord, error) {
	r, ok := s.Payments[p.ID]
	if !ok {
		return r, errors.New("unknown payment")
	}

	if !termsEqual(r.Terms, p) {
		return r, errors.New("payment ID reused with different terms")
	}

	return r, nil
}

func freeCollateral(b Broker) (*big.Int, error) {
	d, err := amount(b.Deposit)
	if err != nil {
		return nil, err
	}

	h, err := amount(b.Held)
	if err != nil {
		return nil, err
	}

	if d.Cmp(h) < 0 {
		return nil, errors.New("collateral invariant violated")
	}

	return new(big.Int).Sub(d, h), nil
}

func release(s *State, p PaymentTerms, consume bool) error {
	b, ok := s.Brokers[p.Broker]
	if !ok {
		return errors.New("unknown broker")
	}

	h, err := amount(b.Held)
	if err != nil {
		return err
	}

	v, err := positive(p.Value)
	if err != nil {
		return err
	}

	if h.Cmp(v) < 0 {
		return errors.New("missing hold")
	}

	h.Sub(h, v)
	b.Held = h.String()

	if consume {
		d, err := amount(b.Deposit)
		if err != nil {
			return err
		}

		if d.Cmp(v) < 0 {
			return errors.New("insufficient collateral")
		}

		b.Deposit = d.Sub(d, v).String()
	}

	s.Brokers[p.Broker] = b

	return nil
}

// Apply clones state before mutating; on error the input state is never modified.
func (s *State) Apply(cfg Config, c Command) (*State, Event, error) {
	if c.ID == "" {
		return nil, Event{}, errors.New("missing command ID")
	}

	if _, ok := cfg.Committees[s.Domain]; !ok {
		return nil, Event{}, errors.New("unknown state domain")
	}

	if h, ok := s.CommandHashes[c.ID]; ok {
		if h != CommandHash(c) {
			return nil, Event{}, errors.New("command ID reused with different content")
		}

		n, err := s.Clone()

		return n, s.Applied[c.ID], err
	}

	n, err := s.Clone()
	if err != nil {
		return nil, Event{}, err
	}

	e, err := n.apply(cfg, c)
	if err != nil {
		return nil, Event{}, err
	}

	n.Applied[c.ID] = e
	n.CommandHashes[c.ID] = CommandHash(c)

	return n, e, nil
}

func (s *State) apply(cfg Config, c Command) (Event, error) {
	e := Event{ID: c.ID}
	manager := s.Domain == cfg.Manager

	switch c.Type {
	case OpTick:
		if err := VerifyActor(cfg, c, cfg.ClockAccount); err != nil {
			return e, err
		}

		if usesWallClock(cfg) {
			if c.Tick != 0 {
				return e, errors.New("block timestamp derived from finalized header")
			}

			e.Type = "ticked"

			return e, nil
		}

		if c.Tick <= s.Clock {
			return e, errors.New("clock must increase")
		}

		s.Clock = c.Tick
		e.Type = "ticked"

		return e, nil
	case OpFund:
		return s.applyFund(cfg, c, manager)
	case OpRegister:
		return s.applyRegister(cfg, c, manager)
	}

	if c.Payment == nil {
		return e, errors.New("missing payment")
	}

	p := *c.Payment
	if c.Type == OpTransfer {
		return s.applyTransfer(cfg, c, p, manager)
	}

	if c.Type == OpUnavailable {
		return s.applyUnavailable(cfg, c, p, manager)
	}

	if err := validateTerms(cfg, p); err != nil {
		return e, err
	}

	return s.applyPaymentOp(cfg, c, p, manager)
}

func (s *State) applyFund(cfg Config, c Command, manager bool) (Event, error) {
	e := Event{ID: c.ID}
	if manager {
		return e, errors.New("funding must debit a transaction shard")
	}

	if err := VerifyActor(cfg, c, c.BrokerID); err != nil {
		return e, err
	}

	if !home(cfg, s.Domain, c.BrokerID) {
		return e, errors.New("funding broker is not in this transaction shard")
	}

	if _, ok := s.Funding[c.ID]; ok {
		return e, errors.New("funding ID already used")
	}

	if c.Gamma != 0 {
		return e, errors.New("broker activity score gamma cannot be self-reported at registration")
	}

	v, err := DepositFor(c.Liquid, cfg.InitialReputation, cfg.MaximumReputation, c.Gamma)
	if err != nil {
		return e, err
	}

	if c.Value != "" && c.Value != v {
		return e, errors.New("funding value differs from collateral formula")
	}

	avail, err := balance(s, c.BrokerID)
	if err != nil {
		return e, err
	}

	liq, _ := positive(c.Liquid)
	if avail.Cmp(liq) < 0 {
		return e, errors.New("declared liquid balance exceeds available funds")
	}

	if err = debit(s, c.BrokerID, v); err != nil {
		return e, err
	}

	s.Funding[c.ID] = FundingRecord{ID: c.ID, BrokerID: c.BrokerID, Value: v, Liquid: c.Liquid, Gamma: c.Gamma}
	e.Type = "funded"
	e.BrokerID = c.BrokerID
	e.Value = v
	e.Liquid = c.Liquid
	e.Gamma = c.Gamma

	return e, nil
}

func (s *State) applyRegister(cfg Config, c Command, manager bool) (Event, error) {
	e := Event{ID: c.ID}
	if !manager {
		return e, errors.New("registration requires manager")
	}

	if err := VerifyActor(cfg, c, c.BrokerID); err != nil {
		return e, err
	}

	if _, ok := s.Brokers[c.BrokerID]; ok {
		return e, errors.New("broker already registered")
	}

	var f *Event
	var fundingDomain string

	for _, pr := range c.Proofs {
		if err := VerifyCertificate(cfg, pr); err != nil {
			return e, err
		}

		if pr.Entry.Domain != cfg.Manager && pr.Entry.Event.Type == "funded" &&
			pr.Entry.Event.BrokerID == c.BrokerID {
			if !home(cfg, pr.Entry.Domain, c.BrokerID) {
				return e, errors.New("funding proof broker is outside its home shard")
			}

			if f != nil {
				return e, errors.New("ambiguous funding proof")
			}

			x := pr.Entry.Event
			f = &x
			fundingDomain = pr.Entry.Domain
		}
	}

	if f == nil || f.BrokerID != c.BrokerID {
		return e, errors.New("missing or mismatched funding proof")
	}

	v, err := DepositFor(f.Liquid, cfg.InitialReputation, cfg.MaximumReputation, f.Gamma)
	if err != nil {
		return e, err
	}

	if v != f.Value {
		return e, errors.New("invalid certified collateral amount")
	}

	if s.ImportedFunding[fundingClaim(fundingDomain, f.ID)] {
		return e, errors.New("funding already imported")
	}

	s.Brokers[c.BrokerID] = Broker{
		ID:         c.BrokerID,
		Deposit:    v,
		Held:       "0",
		Liquid:     f.Liquid,
		Reputation: cfg.InitialReputation,
		Gamma:      f.Gamma,
	}
	s.ImportedFunding[fundingClaim(fundingDomain, f.ID)] = true
	e = *f
	e.Type = "registered"

	return e, nil
}

func (s *State) applyTransfer(cfg Config, c Command, p PaymentTerms, manager bool) (Event, error) {
	e := Event{ID: p.ID, Payment: &p}
	if manager || p.ID == "" || p.Source != s.Domain || p.Destination != s.Domain || p.Broker != "" ||
		cfg.AccountKeys[p.Recipient] == "" ||
		!endpointAllowed(cfg, s.Domain, p.Sender) ||
		!endpointAllowed(cfg, s.Domain, p.Recipient) {
		return e, errors.New("invalid direct transfer route")
	}

	if err := VerifyActor(cfg, c, p.Sender); err != nil {
		return e, err
	}

	if _, ok := s.Payments[p.ID]; ok {
		return e, errors.New("direct payment already exists")
	}

	if p.Nonce != s.Nonces[p.Sender] {
		return e, errors.New("sender nonce mismatch")
	}

	if p.Nonce == ^uint64(0) {
		return e, errors.New("sender nonce exhausted")
	}

	if err := transfer(s, p.Sender, p.Recipient, p.Value); err != nil {
		return e, err
	}

	s.Nonces[p.Sender]++
	s.Payments[p.ID] = PaymentRecord{Terms: p, Status: "transferred"}
	e.Type = "transferred"

	return e, nil
}

func (s *State) applyUnavailable(cfg Config, c Command, p PaymentTerms, manager bool) (Event, error) {
	e := Event{ID: p.ID, Payment: &p}
	if !manager || p.Broker != "" {
		return e, errors.New("unavailability requires manager and no selected broker")
	}

	if err := validateEndpoints(cfg, p); err != nil {
		return e, err
	}

	if err := VerifyActor(cfg, c, p.Sender); err != nil {
		return e, err
	}

	if _, ok := s.Payments[p.ID]; ok {
		return e, errors.New("payment already exists")
	}

	if _, ok := s.Brokers[p.Sender]; ok {
		return e, errors.New("broker cannot also be a payment endpoint")
	}

	if _, ok := s.Brokers[p.Recipient]; ok {
		return e, errors.New("broker cannot also be a payment endpoint")
	}

	if _, err := SelectBrokerForRoute(s, cfg, p.Source, p.Destination, p.Value); !errors.Is(err, ErrNoEligibleBroker) {
		if err == nil {
			return e, errors.New("eligible broker exists")
		}

		return e, err
	}

	s.Payments[p.ID] = PaymentRecord{Terms: p, Status: "unavailable"}
	e.Type = "unavailable"

	return e, nil
}

func (s *State) applyPaymentOp(cfg Config, c Command, p PaymentTerms, manager bool) (Event, error) {
	e := Event{ID: p.ID, Payment: &p}

	switch c.Type {
	case OpReserve:
		if !manager {
			return e, errors.New("reservation requires manager")
		}

		if err := VerifyActor(cfg, c, p.Sender); err != nil {
			return e, err
		}

		if _, ok := s.Payments[p.ID]; ok {
			return e, errors.New("payment already exists")
		}

		if _, ok := s.NonceClaims[nonceClaim(p)]; ok {
			return e, errors.New("source sender nonce already reserved")
		}

		b, ok := s.Brokers[p.Broker]
		if !ok {
			return e, errors.New("unknown broker")
		}

		if b.Reputation < cfg.MinimumReputation {
			return e, errors.New("broker reputation below threshold")
		}

		f, err := freeCollateral(b)
		if err != nil {
			return e, err
		}

		v, _ := positive(p.Value)
		if f.Cmp(v) < 0 {
			return e, errors.New("insufficient free collateral")
		}

		selected, err := SelectBrokerForRoute(s, cfg, p.Source, p.Destination, p.Value)
		if err != nil {
			return e, err
		}

		if selected != p.Broker {
			return e, errors.New("broker differs from manager selection policy")
		}

		h, _ := amount(b.Held)
		b.Held = h.Add(h, v).String()
		s.Brokers[p.Broker] = b
		s.Payments[p.ID] = PaymentRecord{Terms: p, Status: "reserved"}
		s.NonceClaims[nonceClaim(p)] = p.ID
		e.Type = "reserved"

	case OpSourcePay, OpSourceCancel:
		if s.Domain != p.Source {
			return e, errors.New("wrong source domain")
		}

		if err := VerifyActor(cfg, c, p.Sender); err != nil {
			return e, err
		}

		if _, err := boundProof(cfg, c, p, cfg.Manager, "reserved"); err != nil {
			return e, err
		}

		if _, ok := s.Payments[p.ID]; ok {
			return e, errors.New("source payment already terminal")
		}

		if p.Nonce != s.Nonces[p.Sender] {
			return e, errors.New("sender nonce mismatch")
		}

		if p.Nonce == ^uint64(0) {
			return e, errors.New("sender nonce exhausted")
		}

		status := "source_cancelled"

		if c.Type == OpSourcePay {
			if err := VerifyBrokerActor(cfg, c, p.Broker); err != nil {
				return e, err
			}

			if cfg.TimeoutTicks == 0 {
				return e, errors.New("invalid source waiting duration")
			}

			if err := transfer(s, p.Sender, p.Broker, p.Value); err != nil {
				return e, err
			}

			status = "source_paid"
			e.Timestamp = s.Clock
			e.TimeoutTicks = cfg.TimeoutTicks

			if usesWallClock(cfg) {
				if ^uint64(0)-s.Clock < cfg.TimeoutTicks {
					return e, errors.New("source deadline overflow")
				}

				e.Deadline = s.Clock + cfg.TimeoutTicks
			}
		}

		s.Nonces[p.Sender]++
		s.Payments[p.ID] = PaymentRecord{Terms: p, Status: status}
		e.Type = status

	case OpArm:
		if s.Domain != p.Destination {
			return e, errors.New("wrong destination domain")
		}

		src, err := boundProof(cfg, c, p, p.Source, "source_paid")
		if err != nil {
			return e, err
		}

		if err = sourceTiming(src); err != nil {
			return e, err
		}

		if _, ok := s.Payments[p.ID]; ok {
			return e, errors.New("destination payment already exists")
		}

		if ^uint64(0)-s.Clock < src.TimeoutTicks {
			return e, errors.New("invalid timeout")
		}

		deadline, armedAt := s.Clock+src.TimeoutTicks, s.Clock
		if usesWallClock(cfg) {
			if src.Deadline == 0 {
				return e, errors.New("absolute source deadline required")
			}

			deadline, armedAt = src.Deadline, src.Timestamp
		}

		s.Payments[p.ID] = PaymentRecord{
			Terms:        p,
			Status:       "armed",
			Deadline:     deadline,
			TimeoutTicks: src.TimeoutTicks,
			ArmedAt:      armedAt,
		}
		e.Type = "armed"
		e.Deadline = deadline
		e.Timestamp = s.Clock
		e.TimeoutTicks = src.TimeoutTicks

	case OpAttempt:
		if s.Domain != p.Destination {
			return e, errors.New("wrong destination domain")
		}

		if err := VerifyActor(cfg, c, p.Broker); err != nil {
			return e, err
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "armed" {
			return e, errors.New("destination already terminal")
		}

		if err = armedTimingFor(cfg, r, s.Clock); err != nil {
			return e, err
		}

		if c.Attempt == nil {
			return e, errors.New("missing broker attempt")
		}

		switch {
		case s.Clock >= r.Deadline:
			r.Status, r.Reason = "closed", "timeout"
		case c.Attempt.Recipient != p.Recipient:
			r.Status, r.Reason = "closed", "wrong_receiver"
		case c.Attempt.Value != p.Value:
			r.Status, r.Reason = "closed", "wrong_value"
		case transfer(s, p.Broker, p.Recipient, p.Value) != nil:
			r.Status, r.Reason = "closed", "insufficient_liquidity"
		default:
			r.Status = "paid"
		}

		s.Payments[p.ID] = r
		e.Type = r.Status
		e.Reason = r.Reason
		e.Deadline = r.Deadline
		e.Timestamp = s.Clock
		e.TimeoutTicks = r.TimeoutTicks

	case OpClose:
		if s.Domain != p.Destination {
			return e, errors.New("wrong destination domain")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "armed" {
			return e, errors.New("destination already terminal")
		}

		if err = armedTimingFor(cfg, r, s.Clock); err != nil {
			return e, err
		}

		if s.Clock < r.Deadline {
			return e, errors.New("payment deadline not reached")
		}

		r.Status, r.Reason = "closed", "timeout"
		s.Payments[p.ID] = r
		e.Type = "closed"
		e.Reason = r.Reason
		e.Deadline = r.Deadline
		e.Timestamp = s.Clock
		e.TimeoutTicks = r.TimeoutTicks

	case OpFinish:
		if !manager {
			return e, errors.New("finish requires manager")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "reserved" {
			return e, errors.New("manager payment already settled")
		}

		paid, err := boundProof(cfg, c, p, p.Destination, "paid")
		if err != nil {
			return e, err
		}

		if err = terminalTimingFor(cfg, paid); err != nil {
			return e, err
		}

		if err = release(s, p, false); err != nil {
			return e, err
		}

		b := s.Brokers[p.Broker]
		if cfg.Reward < 0 || cfg.MaximumReputation <= 0 {
			return e, errors.New("invalid reward parameters")
		}

		if b.Reputation > int64(^uint64(0)>>1)-cfg.Reward {
			return e, errors.New("reputation overflow")
		}

		b.Reputation += cfg.Reward
		s.Brokers[p.Broker] = b
		r.Status = "finished"
		r.Deadline, r.TimeoutTicks, r.ArmedAt = paid.Deadline, paid.TimeoutTicks, paid.Deadline-paid.TimeoutTicks
		s.Payments[p.ID] = r
		e.Type = "finished"
		e.Deadline, e.TimeoutTicks, e.Timestamp = r.Deadline, r.TimeoutTicks, s.Clock

	case OpCompensate:
		if !manager {
			return e, errors.New("compensation requires manager")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "reserved" {
			return e, errors.New("manager payment already settled")
		}

		closure, err := boundProof(cfg, c, p, p.Destination, "closed")
		if err != nil {
			return e, err
		}

		src, err := boundProof(cfg, c, p, p.Source, "source_paid")
		if err != nil {
			return e, err
		}

		if err = sourceTiming(src); err != nil {
			return e, err
		}

		if err = terminalTimingFor(cfg, closure); err != nil {
			return e, err
		}

		if closure.TimeoutTicks != src.TimeoutTicks || (src.Deadline != 0 && closure.Deadline != src.Deadline) {
			return e, errors.New("closure timing differs from source confirmation")
		}

		if !isValidFailureReason(closure.Reason) {
			return e, errors.New("unknown certified failure reason")
		}

		if err = release(s, p, true); err != nil {
			return e, err
		}

		if cfg.Penalty < 0 {
			return e, errors.New("invalid reputation penalty")
		}

		b := s.Brokers[p.Broker]
		b.Reputation = max(0, b.Reputation-cfg.Penalty)
		s.Brokers[p.Broker] = b
		s.Outbox[p.ID] = Obligation{Payment: p, Value: p.Value}
		r.Status = "compensation_authorized"
		r.Reason = closure.Reason
		r.Deadline, r.TimeoutTicks, r.ArmedAt = closure.Deadline, closure.TimeoutTicks, closure.Deadline-closure.TimeoutTicks
		s.Payments[p.ID] = r
		e.Type = "compensation_authorized"
		e.Value = p.Value
		e.Reason = r.Reason
		e.Deadline, e.TimeoutTicks, e.Timestamp = r.Deadline, r.TimeoutTicks, s.Clock

	case OpDeliver:
		if s.Domain != p.Destination {
			return e, errors.New("wrong destination domain")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "closed" {
			return e, errors.New("destination not closed or already compensated")
		}

		auth, err := boundProof(cfg, c, p, cfg.Manager, "compensation_authorized")
		if err != nil {
			return e, err
		}

		if auth.Value != p.Value || auth.Reason != r.Reason || auth.Deadline != r.Deadline ||
			auth.TimeoutTicks != r.TimeoutTicks {
			return e, errors.New("compensation authorization mismatch")
		}

		if err = credit(s, p.Recipient, p.Value); err != nil {
			return e, err
		}

		r.Status = "compensated"
		s.Payments[p.ID] = r
		e.Type = "compensated"
		e.Value = p.Value
		e.Reason = r.Reason
		e.Deadline, e.TimeoutTicks, e.Timestamp = r.Deadline, r.TimeoutTicks, s.Clock

	case OpAck:
		if !manager {
			return e, errors.New("ack requires manager")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "compensation_authorized" {
			return e, errors.New("manager payment not awaiting compensation ACK")
		}

		receipt, err := boundProof(cfg, c, p, p.Destination, "compensated")
		if err != nil {
			return e, err
		}

		if receipt.Value != p.Value || receipt.Reason != r.Reason || receipt.Deadline != r.Deadline ||
			receipt.TimeoutTicks != r.TimeoutTicks {
			return e, errors.New("ACK amount mismatch")
		}

		o, ok := s.Outbox[p.ID]
		if !ok || o.Acked {
			return e, errors.New("missing or acknowledged outbox")
		}

		o.Acked = true
		s.Outbox[p.ID] = o
		r.Status = "acked"
		s.Payments[p.ID] = r
		e.Type = "acked"
		e.Deadline, e.TimeoutTicks, e.Timestamp = r.Deadline, r.TimeoutTicks, s.Clock

	case OpSourceRollback:
		if s.Domain != p.Source {
			return e, errors.New("wrong source domain for rollback")
		}

		src, err := boundProof(cfg, c, p, p.Source, "source_paid")
		if err != nil {
			return e, err
		}

		if err = sourceTiming(src); err != nil {
			return e, err
		}

		closure, err := boundProof(cfg, c, p, p.Destination, "closed")
		if err != nil {
			return e, err
		}

		if err = terminalTimingFor(cfg, closure); err != nil {
			return e, err
		}

		if closure.TimeoutTicks != src.TimeoutTicks || (src.Deadline != 0 && closure.Deadline != src.Deadline) {
			return e, errors.New("closure timing differs from source confirmation")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "source_paid" {
			return e, errors.New("source payment not eligible for rollback")
		}

		if err = transfer(s, p.Broker, p.Sender, p.Value); err != nil {
			return e, err
		}

		r.Status = "source_rolled_back"
		r.Reason = closure.Reason
		s.Payments[p.ID] = r
		e.Type = "source_rolled_back"
		e.Reason = closure.Reason
		e.Deadline = closure.Deadline
		e.TimeoutTicks = closure.TimeoutTicks
		e.Timestamp = s.Clock

	case OpCancel:
		if !manager {
			return e, errors.New("cancel requires manager")
		}

		r, err := existing(s, p)
		if err != nil {
			return e, err
		}

		if r.Status != "reserved" {
			return e, errors.New("manager payment already settled")
		}

		rolledBack := false
		if _, err = boundProof(cfg, c, p, p.Source, "source_cancelled"); err != nil {
			rb, rbErr := boundProof(cfg, c, p, p.Source, "source_rolled_back")
			if rbErr != nil {
				return e, err
			}

			rolledBack = true
			r.Reason = rb.Reason
		}

		if err = release(s, p, false); err != nil {
			return e, err
		}

		if rolledBack {
			if cfg.Penalty < 0 {
				return e, errors.New("invalid reputation penalty")
			}

			b := s.Brokers[p.Broker]
			b.Reputation = max(0, b.Reputation-cfg.Penalty)
			s.Brokers[p.Broker] = b
			r.Status = "rolled_back"
			e.Type = "cancelled"
			e.Reason = r.Reason
		} else {
			r.Status = "cancelled"
			e.Type = "cancelled"
		}

		s.Payments[p.ID] = r

	default:
		return e, fmt.Errorf("unknown command type %s", c.Type)
	}

	return e, nil
}

// ErrNoEligibleBroker indicates no valid broker has sufficient reputation and free collateral.
var ErrNoEligibleBroker = errors.New("no eligible broker with free collateral")

// SelectBrokerForRoute selects the highest-reputation eligible broker holding funded
// accounts in both source and destination TX shards, breaking ties lexically by ID.
func SelectBrokerForRoute(s *State, cfg Config, source, destination, value string) (string, error) {
	if s.Domain != cfg.Manager {
		return "", errors.New("broker selection requires manager")
	}

	v, err := positive(value)
	if err != nil {
		return "", err
	}

	ids := make([]string, 0, len(s.Brokers))
	for id := range s.Brokers {
		ids = append(ids, id)
	}

	sort.Strings(ids)

	selected := ""
	var rep int64

	for _, id := range ids {
		if source != "" && !home(cfg, source, id) {
			continue
		}

		if destination != "" && !home(cfg, destination, id) {
			continue
		}

		b := s.Brokers[id]
		if b.Reputation < cfg.MinimumReputation {
			continue
		}

		f, err := freeCollateral(b)
		if err != nil {
			return "", err
		}

		if f.Cmp(v) < 0 {
			continue
		}

		if selected == "" || b.Reputation > rep {
			selected = id
			rep = b.Reputation
		}
	}

	if selected == "" {
		return "", ErrNoEligibleBroker
	}

	return selected, nil
}

// TotalConserved sums all backed value across TX shards, MS collateral deposits,
// un-imported funding records, and undelivered compensation outbox obligations.
func TotalConserved(states map[string]*State) (*big.Int, error) {
	total := new(big.Int)
	seenDomains := map[string]bool{}
	imported := map[string]bool{}
	delivered := map[string]PaymentTerms{}

	for domain, s := range states {
		if s == nil || s.Domain != domain || seenDomains[s.Domain] {
			return nil, errors.New("invalid or duplicate shard state")
		}

		seenDomains[s.Domain] = true

		for id, yes := range s.ImportedFunding {
			if yes {
				if imported[id] {
					return nil, errors.New("duplicate imported funding")
				}

				imported[id] = true
			}
		}

		for id, p := range s.Payments {
			if p.Status == "compensated" {
				if _, ok := delivered[id]; ok {
					return nil, errors.New("duplicate compensation destination")
				}

				delivered[id] = p.Terms
			}
		}
	}

	add := func(value string) error {
		v, err := amount(value)
		if err != nil {
			return err
		}

		total.Add(total, v)

		return nil
	}

	for _, s := range states {
		for _, value := range s.Accounts {
			if err := add(value); err != nil {
				return nil, err
			}
		}

		for _, b := range s.Brokers {
			if _, err := freeCollateral(b); err != nil {
				return nil, err
			}

			if err := add(b.Deposit); err != nil {
				return nil, err
			}
		}

		for id, f := range s.Funding {
			if !imported[fundingClaim(s.Domain, id)] {
				if err := add(f.Value); err != nil {
					return nil, err
				}
			}
		}

		for id, o := range s.Outbox {
			if p, ok := delivered[id]; ok {
				if !termsEqual(p, o.Payment) || o.Value != p.Value {
					return nil, errors.New("outbox destination binding mismatch")
				}

				continue
			}

			if o.Acked {
				return nil, errors.New("acknowledged outbox lacks destination credit")
			}

			if err := add(o.Value); err != nil {
				return nil, err
			}
		}
	}

	return total, nil
}
