.PHONY: install test consumer producer

install:
	python -m pip install -r requirements.txt

test:
	PYTHONPATH=. pytest -q

consumer:
	python -m event_app.consumer

producer:
	python -m event_app.producer --count 5
