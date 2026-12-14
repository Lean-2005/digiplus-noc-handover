"""Entry point:  python run.py   (see README.md)"""
import sys

from nightshift.cli import main

if __name__ == "__main__":          # this guard matters on Windows, where worker processes re-import this file
    sys.exit(main())
