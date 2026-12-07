package extension

import (
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/store"
)

// WithCerts sets the client certificate block (certs), as given, Enabled
// included: the tenant CAs, the device certificates they issue and
// certificate login. The config key certs does the same. The broker's TLS
// listener must ask for client certificates (broker.tls.client_auth:
// request) for a device to log in with one.
func WithCerts(cfg pki.Config) Option {
	return func(e *Extension) { e.config.Certs = cfg }
}

// certs is what Start builds for client certificates when they are on.
type certs struct {
	authn   *auth.Certificates
	service *service.Certificates
}

// newCerts builds the certificate authenticator, nil when certs are off.
// The service comes later (bindService), once the reactor it reports to
// exists.
func (e *Extension) newCerts(st store.Store, tenants *service.Tenants) *certs {
	if !e.config.Certs.Enabled {
		return nil
	}

	if !e.config.Broker.TLS.ClientAuthRequested() {
		e.Logger().Warn("tether: certs are on but broker.tls.client_auth is not request, so no device can log in with a certificate yet")
	}

	return &certs{authn: auth.NewCertificates(st, st, tenants)}
}

// bindService builds the certificate service on the reactor inv.
func (c *certs) bindService(cfg pki.Config, st store.Store, tenants *service.Tenants, inv service.Invalidator) error {
	if c == nil {
		return nil
	}

	svc, err := service.NewCertificates(st, tenants, cfg, service.WithInvalidator(inv))
	if err != nil {
		return err
	}

	c.service = svc

	return nil
}

// connectAuth puts the certificate authenticator in front of next.
func (c *certs) connectAuth(next auth.Authenticator) auth.Authenticator {
	if c == nil {
		return next
	}

	return auth.WithClientCertificates(c.authn, next)
}

// evict drops a key ID or a certificate serial from both authenticators'
// caches. A key ID never matches a serial, so one func serves both.
func (c *certs) evict(keys *auth.Keysmith) func(string) {
	if c == nil {
		return keys.Evict
	}

	return func(principal string) {
		keys.Evict(principal)
		c.authn.Evict(principal)
	}
}

// devicesOption makes a device revoke or delete revoke its certificates.
func (c *certs) devicesOption() service.DevicesOption {
	if c == nil {
		return func(*service.Devices) {}
	}

	return service.WithCertificates(c.service)
}

// api is the service the REST API serves, nil when certs are off.
func (c *certs) api() *service.Certificates {
	if c == nil {
		return nil
	}

	return c.service
}
