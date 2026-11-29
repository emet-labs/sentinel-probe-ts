/**
 * The `Authorization: Bearer` header a Probe sends when Sentinel's operator
 * configured `SENTINEL_API_TOKENS_FILE` (#457). Absent, no header is sent:
 * a loopback Sentinel without a token file accepts unauthenticated exports.
 *
 * @throws TypeError when `token` is given but blank or not an RFC 6750
 *   `b64token`, so a misconfigured Probe fails at construction, not on its
 *   first refused export.
 */
export function bearerHeaders(
  token: string | undefined,
): Record<string, string> {
  if (token === undefined) {
    return {};
  }
  const trimmed = token.trim();
  if (trimmed === "") {
    throw new TypeError("bearerToken must not be blank");
  }
  if (!/^[A-Za-z0-9\-._~+/]+=*$/.test(trimmed)) {
    throw new TypeError("bearerToken must be an RFC 6750 b64token");
  }
  return { authorization: `Bearer ${trimmed}` };
}
