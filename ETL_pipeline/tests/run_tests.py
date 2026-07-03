%pip install pytest

import sys
import os
import shutil


sys.dont_write_bytecode = True

import pytest

pytest.main([
    "/Workspace/Users/ipsa309@gmail.com/ETL_pipeline/tests/", 
    "-v"
])
