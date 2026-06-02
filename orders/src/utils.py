
def check_jwt_payload_fields(data: dict):
    required_fields = {'sub', 'iat', 'jti', 'type', 'exp', 'email'}

    if required_fields.issubset(data.keys()):
        return True
    return False

