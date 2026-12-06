import uuid

import pytest
import requests

from helpers import TEST_PREFIX, USERS

pytestmark = pytest.mark.usefixtures("stack")


def unique_name():
    return f"{TEST_PREFIX}{uuid.uuid4().hex[:8]}"


def register(name, password="pass1234"):
    return requests.post(
        f"{USERS}/register",
        json={"username": name, "password": password},
        timeout=10,
    )


def login(name, password="pass1234"):
    return requests.post(
        f"{USERS}/login",
        json={"username": name, "password": password},
        timeout=10,
    )


# ------------------------------------------------------------------
# Registration
# ------------------------------------------------------------------

def test_register_creates_an_account():
    name = unique_name()
    r = register(name)
    assert r.status_code == 200
    assert r.json() == {"status": "registered", "username": name}


def test_registering_the_same_name_twice_is_rejected():
    name = unique_name()
    assert register(name).status_code == 200
    assert register(name).status_code == 409


def test_short_password_is_rejected():
    assert register(unique_name(), "abc").status_code == 400


def test_empty_username_is_rejected():
    assert register("   ").status_code == 400


def test_usernames_are_case_insensitive():
    name = unique_name()
    r = register(name.upper())
    assert r.status_code == 200
    assert r.json()["username"] == name  # stored in lowercase
    assert login(name.upper()).status_code == 200
    assert register(name).status_code == 409


# ------------------------------------------------------------------
# Login
# ------------------------------------------------------------------

def test_login_returns_a_token():
    name = unique_name()
    register(name)
    r = login(name)
    assert r.status_code == 200
    assert r.json()["username"] == name
    assert len(r.json()["token"]) >= 16


def test_wrong_password_is_rejected():
    name = unique_name()
    register(name)
    assert login(name, "wrong-password").status_code == 401


def test_unknown_user_is_rejected():
    assert login(unique_name()).status_code == 401


def test_each_login_gives_a_different_token():
    name = unique_name()
    register(name)
    first = login(name).json()["token"]
    second = login(name).json()["token"]
    assert first != second


# ------------------------------------------------------------------
# Token verification (used by the gateway)
# ------------------------------------------------------------------

def test_verify_accepts_a_valid_token():
    name = unique_name()
    register(name)
    token = login(name).json()["token"]
    r = requests.get(f"{USERS}/verify", params={"token": token}, timeout=10)
    assert r.status_code == 200
    assert r.json()["username"] == name


def test_verify_rejects_an_invalid_token():
    r = requests.get(f"{USERS}/verify", params={"token": "not-a-token"}, timeout=10)
    assert r.status_code == 401


def test_verify_rejects_an_empty_token():
    r = requests.get(f"{USERS}/verify", params={"token": ""}, timeout=10)
    assert r.status_code == 401


# ------------------------------------------------------------------
# User list and security
# ------------------------------------------------------------------

def test_user_list_contains_registered_users():
    name = unique_name()
    register(name)
    users = requests.get(f"{USERS}/users", timeout=10).json()["users"]
    assert name in users
    assert users == sorted(users)


def test_sql_injection_in_the_username_is_harmless():
    evil = f"{TEST_PREFIX}'; DROP TABLE users; --"
    assert register(evil).status_code == 200

    # The table still exists, and the text was stored as plain data.
    r = requests.get(f"{USERS}/users", timeout=10)
    assert r.status_code == 200
    assert evil.strip().lower() in r.json()["users"]
    assert login(evil).status_code == 200