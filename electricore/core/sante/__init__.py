"""Santé : le signalement et les vérifications de donnée (sixième rôle du cœur, ADR-0060)."""

from electricore.core.sante.signalement import SUJETS, Signalement, Sujet
from electricore.core.sante.verifications import VERIFICATIONS, Verification

__all__ = ["SUJETS", "Signalement", "Sujet", "VERIFICATIONS", "Verification"]
