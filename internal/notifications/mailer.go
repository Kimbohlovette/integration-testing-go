package notifications

import (
	"context"
	"net/smtp"
)

// Message is one email.
type Message struct {
	To      string
	Subject string
	Body    string
}

// Mailer sends email. SMTPMailer is the real one; tests use a fake that
// records what it was asked to send.
type Mailer interface {
	Send(ctx context.Context, m Message) error
}

// SMTPMailer sends email through an SMTP server. In docker compose that's
// Mailpit, which shows the emails at http://localhost:8025.
type SMTPMailer struct {
	Addr string // host:port
	From string
}

// Send sends m.
func (s SMTPMailer) Send(_ context.Context, m Message) error {
	msg := "From: " + s.From + "\r\n" +
		"To: " + m.To + "\r\n" +
		"Subject: " + m.Subject + "\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n" +
		"\r\n" + m.Body + "\r\n"
	return smtp.SendMail(s.Addr, nil, s.From, []string{m.To}, []byte(msg))
}
