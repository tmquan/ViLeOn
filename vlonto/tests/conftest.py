"""pytest: import the package from <repo>/vlonto whatever the working directory, so that
`python -m pytest vlonto/tests` from the repository root collects every test file."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
