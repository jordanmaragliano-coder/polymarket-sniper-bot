#!/usr/bin/env python3
"""Entry point for the Resolution Sniper bot."""
import asyncio
import sys
import os

# Ensure project root is in path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.sniper import Sniper
from src.config import load_config


def main():
    config = load_config()
    sniper = Sniper(config)
    asyncio.run(sniper.run())


if __name__ == "__main__":
    main()
