"""
Tests unitaires pour l'API
"""
import secrets

import pytest
from fastapi.testclient import TestClient
from app.main import app

client = TestClient(app)


def nouveau_compte():
    """Identifiants jetables : aucun mot de passe écrit dans le code"""
    return {"username": f"test_{secrets.token_hex(8)}", "password": secrets.token_urlsafe(16)}


@pytest.fixture(scope="module")
def compte():
    identifiants = nouveau_compte()
    assert client.post("/auth/register", json=identifiants).status_code == 200
    return identifiants


# ===== TESTS AUTHENTIFICATION =====

def test_login_success(compte):
    """Test login avec credentials valides"""
    response = client.post("/auth/login", json=compte)
    assert response.status_code == 200
    assert "access_token" in response.json()
    assert response.json()["token_type"] == "bearer"



def test_register():
    """Test création utilisateur"""
    response = client.post("/auth/register", json=nouveau_compte())
    assert response.status_code == 200
    assert "user_id" in response.json()


# ===== TESTS PREDICTION =====


def test_prediction_with_auth(compte):
    """Test prédiction avec authentification"""
    # D'abord login
    login = client.post("/auth/login", json=compte)
    token = login.json()["access_token"]
    
    # Puis prédiction
    response = client.post(
        "/predict/",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "trip_distance": 2.5,
            "fare_amount": 12.0,
            "total_amount": 16.5,
            "passenger_count": 1,
            "VendorID": 1,
            "PULocationID": 161,
            "DOLocationID": 236
        }
    )
    assert response.status_code == 200
    data = response.json()
    assert "estimated_duration" in data
    assert data["estimated_duration"] > 0
