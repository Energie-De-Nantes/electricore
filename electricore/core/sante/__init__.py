"""Santé : le signalement et les vérifications (sixième rôle du cœur, ADR-0060)."""

from electricore.core.sante.signalement import SUJETS, Signalement, Sujet, TypeSujet
from electricore.core.sante.verifications import (
    VERIFICATIONS,
    ExecutionEnEchec,
    Lecture,
    Lectures,
    Verification,
    choisir,
    jouer,
    lectures_requises,
)

__all__ = [
    "SUJETS",
    "Signalement",
    "Sujet",
    "TypeSujet",
    "VERIFICATIONS",
    "ExecutionEnEchec",
    "Lecture",
    "Lectures",
    "Verification",
    "choisir",
    "jouer",
    "lectures_requises",
]
