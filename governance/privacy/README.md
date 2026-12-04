# Privacy engineering lab

Run the deterministic unit tests:

```bash
cd governance/privacy
python -m pip install pytest
pytest -q
```

The module demonstrates metadata validation, a simple classification flow check, best-effort masking of common email/Indian mobile/secret-like strings, keyed pseudonymous references, and AI-context field allowlisting.

Limitations:
- Regex redaction misses formats and context; it is not a DLP engine.
- HMAC references are pseudonymous, not anonymous. They remain linkable and require key governance.
- The helper does not determine lawful basis, consent, notice validity, retention obligations, or data-principal identity.
- Never use a user-supplied identifier as proof of identity or authorisation.
- Production deletion must reach all copies, derived data, caches, indexes, backups according to the approved policy and legal holds.
