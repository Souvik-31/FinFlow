import sys

from .extract import fetch
from .generator import generate
from .load import load
from .reconcile import reconcile
from .transform import transform

if __name__ == "__main__":
    day = sys.argv[1]
    print(reconcile(load(transform(day, generate(day), fetch(day)))))
