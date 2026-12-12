SHELL := bash
.PHONY: start stop status test smoke experiment
start stop status test smoke experiment:
	bash scripts/safefog.sh $@

