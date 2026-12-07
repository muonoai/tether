package api

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/xraph/forge"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/tenantcfg"
)

// pemContentType is the type of GET .../ca/crl.
const pemContentType = "application/x-pem-file"

// defaultCertRevokeReason is what a certificate revoke records when the
// request gives no reason.
const defaultCertRevokeReason = "revoked through the admin api"

// errCertsOff is what every certificate route answers without
// Services.Certificates: 501, like the other features a deployment turns off.
var errCertsOff = fmt.Errorf("%w: client certificates are off (certs.enabled)", tether.ErrNotConfigured)

// createCABody is the optional body of POST .../ca. Validity is a duration
// string such as "87600h" (or a number of nanoseconds).
type createCABody struct {
	CommonName string              `json:"common_name"`
	Validity   *tenantcfg.Duration `json:"validity"`
}

// issueRequest is POST .../devices/:deviceId/certificates.
type issueRequest struct {
	TenantID    string              `path:"tenantId"`
	DeviceID    string              `path:"deviceId"`
	CSRPEM      string              `json:"csr_pem"`
	Validity    *tenantcfg.Duration `json:"validity,omitempty"`
	RequireCert bool                `json:"require_cert,omitempty"`
}

// serialPath binds the tenant and the certificate serial of a path.
type serialPath struct {
	TenantID string `path:"tenantId"`
	Serial   string `path:"serial"`
}

// deviceAuthRequest is PUT .../devices/:deviceId/auth.
type deviceAuthRequest struct {
	TenantID     string `path:"tenantId"`
	DeviceID     string `path:"deviceId"`
	CertRequired *bool  `json:"cert_required"`
}

func (a *API) registerCertificates(r forge.Router) error {
	t := r.Group("/v1/tenants/:tenantId", forge.WithGroupTags("certificates"))

	return errors.Join(
		t.POST("/ca", audited(a, caCreated, a.createCA), forge.WithName("createTenantCA"),
			forge.WithSummary("Create the tenant's client certificate CA")),
		t.GET("/ca", a.getCA, forge.WithName("getTenantCA"), forge.WithSummary("Get the tenant's CA certificate")),
		t.GET("/ca/crl", a.getCRL, forge.WithName("getTenantCRL"),
			forge.WithSummary("Get the tenant's CRL, PEM, signed by its CA")),
		t.POST("/devices/:deviceId/certificates", a.issueCertificate, forge.WithName("issueDeviceCertificate"),
			forge.WithSummary("Sign a device's CSR with the tenant's CA")),
		t.GET("/devices/:deviceId/certificates", a.listCertificates, forge.WithName("listDeviceCertificates"),
			forge.WithSummary("List a device's certificates")),
		t.POST("/certificates/:serial/revoke", audited(a, certificateRevoked, a.revokeCertificate),
			forge.WithName("revokeCertificate"), forge.WithSummary("Revoke a certificate and close its connections")),
		t.PUT("/devices/:deviceId/auth", audited(a, deviceAuthSet, a.setDeviceAuth), forge.WithName("setDeviceAuth"),
			forge.WithSummary("Require a device to connect with a client certificate, or stop requiring it")),
	)
}

func (a *API) createCA(c forge.Context, req *tenantPath) (*empty, error) {
	if a.Certificates == nil {
		return nil, mapError(errCertsOff)
	}

	tid, err := parseTenantID(req.TenantID)
	if err != nil {
		return nil, mapError(err)
	}

	var body createCABody
	err = optionalBody(c, &body)
	if err != nil {
		return nil, err
	}

	ca, err := a.Certificates.CreateCA(c.Context(), tid, service.CreateCAInput{
		CommonName: body.CommonName,
		Validity:   durationOf(body.Validity),
	})
	if err != nil {
		return nil, a.fail("create tenant CA", err)
	}

	return written(c.JSON(http.StatusCreated, ca))
}

func (a *API) getCA(c forge.Context, req *tenantPath) (*service.CertificateAuthority, error) {
	if a.Certificates == nil {
		return nil, mapError(errCertsOff)
	}

	tid, err := parseTenantID(req.TenantID)
	if err != nil {
		return nil, mapError(err)
	}

	ca, err := a.Certificates.GetCA(c.Context(), tid)
	if err != nil {
		return nil, a.fail("get tenant CA", err)
	}

	return ca, nil
}

func (a *API) getCRL(c forge.Context, req *tenantPath) (*empty, error) {
	if a.Certificates == nil {
		return nil, mapError(errCertsOff)
	}

	tid, err := parseTenantID(req.TenantID)
	if err != nil {
		return nil, mapError(err)
	}

	crl, err := a.Certificates.CRL(c.Context(), tid)
	if err != nil {
		return nil, a.fail("get tenant CRL", err)
	}

	c.SetHeader("Content-Type", pemContentType)
	c.SetHeader("Cache-Control", "no-cache")

	w := c.Response()
	w.WriteHeader(http.StatusOK)

	if _, err := w.Write(crl); err != nil {
		a.Logger.Warn("tether/api: writing the CRL failed", "error", err)
	}

	return written(nil)
}

// issueCertificate records its own audit event: the serial is known only
// once it succeeded.
func (a *API) issueCertificate(c forge.Context, req *issueRequest) (*empty, error) {
	ev := audit.Event{Action: audit.ActionCertificateIssue, TenantID: req.TenantID, Subject: req.DeviceID, Meta: audit.Target(req.DeviceID)}
	if req.RequireCert {
		ev.Meta[audit.MetaCertRequired] = true
	}

	err := a.issue(c, req, &ev)
	a.record(c, ev, err)

	return written(err)
}

// issue signs the certificate and writes it, and puts its serial on ev.
func (a *API) issue(c forge.Context, req *issueRequest, ev *audit.Event) error {
	if a.Certificates == nil {
		return mapError(errCertsOff)
	}

	tid, did, err := parseDevicePath(req.TenantID, req.DeviceID)
	if err != nil {
		return mapError(err)
	}

	issued, err := a.Certificates.Issue(c.Context(), tid, did, service.IssueInput{
		CSRPEM:      req.CSRPEM,
		Validity:    durationOf(req.Validity),
		RequireCert: req.RequireCert,
	})
	if err != nil {
		return a.fail("issue device certificate", err)
	}

	ev.Meta[audit.MetaSerial] = issued.Serial

	return c.JSON(http.StatusCreated, issued)
}

func (a *API) listCertificates(c forge.Context, req *devicePath) (*list[*pki.Certificate], error) {
	if a.Certificates == nil {
		return nil, mapError(errCertsOff)
	}

	tid, did, err := parseDevicePath(req.TenantID, req.DeviceID)
	if err != nil {
		return nil, mapError(err)
	}

	certs, err := a.Certificates.List(c.Context(), tid, did)
	if err != nil {
		return nil, a.fail("list device certificates", err)
	}

	out := items(certs)

	return &out, nil
}

func (a *API) revokeCertificate(c forge.Context, req *serialPath) (*pki.Certificate, error) {
	if a.Certificates == nil {
		return nil, mapError(errCertsOff)
	}

	tid, err := parseTenantID(req.TenantID)
	if err != nil {
		return nil, mapError(err)
	}

	var body revokeBody
	err = optionalBody(c, &body)
	if err != nil {
		return nil, err
	}

	reason := body.Reason
	if reason == "" {
		reason = defaultCertRevokeReason
	}

	rec, err := a.Certificates.Revoke(c.Context(), tid, req.Serial, reason)
	if err != nil {
		return nil, a.fail("revoke certificate", err)
	}

	return rec, nil
}

func (a *API) setDeviceAuth(c forge.Context, req *deviceAuthRequest) (*device.Device, error) {
	if a.Certificates == nil {
		return nil, mapError(errCertsOff)
	}

	tid, did, err := parseDevicePath(req.TenantID, req.DeviceID)
	if err != nil {
		return nil, mapError(err)
	}

	if req.CertRequired == nil {
		return nil, mapError(fmt.Errorf("%w: cert_required is required", tether.ErrInvalidInput))
	}

	d, err := a.Certificates.SetCertRequired(c.Context(), tid, did, *req.CertRequired)
	if err != nil {
		return nil, a.fail("set device auth", err)
	}

	return d, nil
}

// durationOf is the request's duration, zero when it gave none.
func durationOf(d *tenantcfg.Duration) time.Duration {
	if d == nil {
		return 0
	}

	return time.Duration(*d)
}

// caCreated describes POST .../ca.
func caCreated(req *tenantPath) audit.Event {
	return audit.Event{Action: audit.ActionCACreate, TenantID: req.TenantID, Meta: audit.Target(req.TenantID)}
}

// certificateRevoked describes POST .../certificates/:serial/revoke.
func certificateRevoked(req *serialPath) audit.Event {
	serial := pki.NormalizeSerial(req.Serial)
	ev := audit.Event{Action: audit.ActionCertificateRevoke, TenantID: req.TenantID, Meta: audit.Target(serial)}
	ev.Meta[audit.MetaSerial] = serial

	return ev
}

// deviceAuthSet describes PUT .../devices/:deviceId/auth.
func deviceAuthSet(req *deviceAuthRequest) audit.Event {
	ev := deviceEvent(audit.ActionDeviceAuth)(&devicePath{TenantID: req.TenantID, DeviceID: req.DeviceID})
	if req.CertRequired != nil {
		ev.Meta[audit.MetaCertRequired] = *req.CertRequired
	}

	return ev
}
