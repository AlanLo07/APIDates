"""Resolve the shared couple from the two registered Cognito users."""
import hashlib


class CoupleError(ValueError):
    def __init__(self, message, status_code):
        super().__init__(message)
        self.status_code = status_code


def couple_context(event, cognito, user_pool_id):
    claims = event.get("requestContext", {}).get("authorizer", {}).get("jwt", {}).get("claims", {})
    sub = str(claims.get("sub") or "").strip()
    if not sub:
        raise CoupleError("Usuario no autenticado", 401)
    if not user_pool_id:
        raise CoupleError("Falta configurar COGNITO_USER_POOL_ID", 503)
    users = []
    params = {"UserPoolId": user_pool_id, "Limit": 3}
    while True:
        response = cognito.list_users(**params)
        for profile in response.get("Users", []):
            attrs = {entry["Name"]: entry["Value"] for entry in profile.get("Attributes", [])}
            users.append({"sub": str(attrs.get("sub") or "").strip(),
                          "name": str(attrs.get("name") or "").strip()})
        if len(users) > 2:
            raise CoupleError("Se requieren exactamente dos usuarios en Cognito", 503)
        token = response.get("PaginationToken")
        if not token:
            break
        params["PaginationToken"] = token
    subs = sorted(user["sub"] for user in users)
    if len(subs) != 2 or not all(subs) or subs[0] == subs[1]:
        raise CoupleError("Se requieren dos usuarios con identificadores diferentes", 503)
    if sub not in subs:
        raise CoupleError("El usuario no pertenece a la pareja", 403)
    digest = hashlib.sha256("|".join(subs).encode("utf-8")).hexdigest()[:24]
    return {"pk": f"COUPLE#{digest}", "sub": sub, "users": users}
