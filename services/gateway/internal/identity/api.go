package identity

import (
	"errors"
	"net/http"

	"goflow/pkg/auth"
	"goflow/pkg/httpx"
)

// Handlers returns the account endpoints by route pattern.
func (s *Service) Handlers() map[string]httpx.Handler {
	return map[string]httpx.Handler{
		"POST /api/v1/auth/register": s.register,
		"POST /api/v1/auth/login":    s.login,
		"POST /api/v1/auth/refresh":  s.refresh,
		"POST /api/v1/auth/logout":   s.logout,
	}
}

func translate(err error) error {
	switch {
	case errors.Is(err, ErrInvalid):
		return httpx.NewError(http.StatusUnprocessableEntity, "INVALID", err.Error())
	case errors.Is(err, ErrEmailTaken):
		return httpx.NewError(http.StatusConflict, "EMAIL_TAKEN", err.Error())
	case errors.Is(err, ErrCredentials), errors.Is(err, ErrSession):
		return httpx.NewError(http.StatusUnauthorized, "UNAUTHENTICATED", err.Error())
	}
	return err
}

func (s *Service) register(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[struct{ Email, Name, Password string }](r)
	if err != nil {
		return err
	}
	u, err := s.Register(r.Context(), body.Email, body.Name, body.Password, auth.Customer)
	if err != nil {
		return translate(err)
	}
	return httpx.WriteJSON(w, http.StatusCreated, u)
}

func (s *Service) login(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[struct{ Email, Password string }](r)
	if err != nil {
		return err
	}
	t, err := s.Login(r.Context(), body.Email, body.Password)
	if err != nil {
		return translate(err)
	}
	return httpx.WriteJSON(w, http.StatusOK, t)
}

type refreshBody struct {
	RefreshToken string `json:"refreshToken"`
}

func (s *Service) refresh(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[refreshBody](r)
	if err != nil {
		return err
	}
	t, err := s.Refresh(r.Context(), body.RefreshToken)
	if err != nil {
		return translate(err)
	}
	return httpx.WriteJSON(w, http.StatusOK, t)
}

func (s *Service) logout(w http.ResponseWriter, r *http.Request) error {
	body, err := httpx.Decode[refreshBody](r)
	if err != nil {
		return err
	}
	if err := s.Logout(r.Context(), body.RefreshToken); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
