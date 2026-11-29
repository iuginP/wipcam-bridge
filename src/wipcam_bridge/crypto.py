from __future__ import annotations

from dataclasses import dataclass

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes


AUTH_TYPE_REQ = 1
AUTH_TYPE_RESP = 2
AUTH_TYPE_OK = 3
AUTH_TYPE_FAILED = 4

STREAM_TYPE_AUTH = 1
STREAM_TYPE_IOCTRL = 4
# Some camera firmwares (e.g. Visortech NX4362, DID prefix COPG) stay silent after
# PUNCH/READY until the client sends an empty stream-type-6 message on channel 0;
# only then do they issue the AUTH_TYPE_REQ challenge.
STREAM_TYPE_SESSION_START = 6


def security_code_key(security_code: str) -> bytes:
    raw = security_code.encode("ascii", errors="strict")
    return raw[:16].ljust(16, b"\x00")


def aes_ecb_encrypt_block(key: bytes, block: bytes) -> bytes:
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    encryptor = cipher.encryptor()
    return encryptor.update(block) + encryptor.finalize()


def aes_ecb_decrypt_block(key: bytes, block: bytes) -> bytes:
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    decryptor = cipher.decryptor()
    return decryptor.update(block) + decryptor.finalize()


def build_auth_response_token(security_code: str, challenge: bytes) -> bytes:
    if len(challenge) != 16:
        raise ValueError("auth challenge must be 16 bytes")
    return aes_ecb_encrypt_block(security_code_key(security_code), challenge)


def derive_session_key(security_code: str, auth_ok_token: bytes) -> bytes:
    if len(auth_ok_token) != 16:
        raise ValueError("AUTH_OK token must be 16 bytes")
    return aes_ecb_decrypt_block(security_code_key(security_code), auth_ok_token)


@dataclass(slots=True)
class AuthMessage:
    auth_type: int
    token: bytes


@dataclass(slots=True)
class IoCtrlMessage:
    ioctrl_type: int
    body: bytes
    xor_key: int


def parse_auth_message(app_message: bytes) -> AuthMessage:
    if len(app_message) < 20:
        raise ValueError("auth app message too short")
    auth_type = int.from_bytes(app_message[4:6], "little")
    data_size = int.from_bytes(app_message[6:8], "little")
    token = app_message[20 : 20 + data_size]
    return AuthMessage(auth_type=auth_type, token=token)


def build_session_start_message() -> bytes:
    payload_size = 16
    app = bytearray(4 + payload_size)
    app[0:3] = payload_size.to_bytes(4, "little")[:3]
    app[3] = STREAM_TYPE_SESSION_START
    return bytes(app)


def build_auth_message(auth_type: int, token: bytes) -> bytes:
    payload_size = 16 + len(token)
    app = bytearray(4 + payload_size)
    app[0:3] = payload_size.to_bytes(4, "little")[:3]
    app[3] = STREAM_TYPE_AUTH
    app[4:6] = auth_type.to_bytes(2, "little")
    app[6:8] = len(token).to_bytes(2, "little")
    app[20:] = token
    return bytes(app)


def decrypt_ioctrl_message(app_message: bytes, session_key: bytes) -> IoCtrlMessage:
    if len(app_message) < 20:
        raise ValueError("IOCTRL app message too short")
    encrypted_head = app_message[4:20]
    head = aes_ecb_decrypt_block(session_key, encrypted_head)
    ioctrl_type = int.from_bytes(head[0:2], "little")
    body_size = int.from_bytes(head[2:4], "little")
    xor_key = head[4]
    body = bytearray(app_message[20 : 20 + body_size])
    if body_size:
        for index in range(len(body)):
            body[index] ^= xor_key
    return IoCtrlMessage(ioctrl_type=ioctrl_type, body=bytes(body), xor_key=xor_key)


def encrypt_ioctrl_message(
    ioctrl_type: int,
    body: bytes,
    session_key: bytes,
    *,
    xor_key: int,
) -> bytes:
    payload_size = 16 + len(body)
    app = bytearray(4 + payload_size)
    app[0:3] = payload_size.to_bytes(4, "little")[:3]
    app[3] = STREAM_TYPE_IOCTRL

    head = bytearray(16)
    head[0:2] = ioctrl_type.to_bytes(2, "little")
    head[2:4] = len(body).to_bytes(2, "little")
    head[4] = xor_key & 0xFF
    app[4:20] = aes_ecb_encrypt_block(session_key, bytes(head))

    encoded_body = bytearray(body)
    for index in range(len(encoded_body)):
        encoded_body[index] ^= xor_key & 0xFF
    app[20:] = encoded_body
    return bytes(app)
