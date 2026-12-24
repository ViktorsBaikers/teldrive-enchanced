package botgateway

import (
	"errors"
	"sync"
	"time"
)

const (
	// loginKept is how long a login must last to count as good.
	loginKept    = time.Hour
	loginWait    = time.Minute
	loginWaitMax = time.Hour
)

// errLoginWait reports a bot that must not log in yet.
var errLoginWait = errors.New("Telegram dropped the last login of this bot soon after it")

type userBot struct{ userID, botID int64 }

// botLogins makes a bot wait before its next login when Telegram dropped the last
// one soon. Otherwise it would log in at every start, and Telegram limits logins.
// It knows only the logins of this process.
type botLogins struct {
	mu   sync.Mutex
	bots map[userBot]*botLogin
}

type botLogin struct {
	at    time.Time
	again bool          // it replaced a lost one
	wait  time.Duration // the last one; the next is twice as long
	until time.Time     // set when the loss of this login was noticed
}

// loginUse is one client of a bot and since when it uses the login.
type loginUse struct {
	bot   userBot
	since time.Time
}

// lost returns how long the bot must wait before it logs in, now that the login of
// a client is dead, how long that login lasted, and whether its loss is new.
func (l *botLogins) lost(login *loginUse) (wait, lasted time.Duration, first bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	last := l.bots[login.bot]
	if last == nil || !last.again || login.since.Before(last.at) { // then another client logged in meanwhile
		return 0, 0, false
	}
	if !last.until.IsZero() {
		return max(time.Until(last.until), 0), 0, false
	}
	lasted = time.Since(last.at)
	if lasted >= loginKept {
		last.wait = 0
		return 0, lasted, false
	}
	last.wait = min(max(2*last.wait, loginWait), loginWaitMax)
	last.until = time.Now().Add(last.wait)
	return last.wait, lasted, true
}

// loggedIn notes a new login; again says that the bot had one before.
func (l *botLogins) loggedIn(login *loginUse, again bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	next := &botLogin{at: time.Now(), again: again}
	if last := l.bots[login.bot]; last != nil {
		next.wait = last.wait
	}
	if l.bots == nil {
		l.bots = make(map[userBot]*botLogin)
	}
	l.bots[login.bot] = next
	login.since = next.at
}

func (l *botLogins) waiting(bot userBot) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	last := l.bots[bot]
	return last != nil && time.Now().Before(last.until)
}
