"""Pone la raíz del repo en sys.path para importar common.* y orquestacion.* en las pruebas."""
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
