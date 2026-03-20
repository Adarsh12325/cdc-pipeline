#!/bin/bash
pip install pytest requests pymongo || pip3 install pytest requests pymongo
pytest test/ -v --tb=short -s
