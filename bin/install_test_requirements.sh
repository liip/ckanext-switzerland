#!/bin/bash

# Install requirements and ckanext
pip install -e /__w/ckanext-switzerland/ckanext-switzerland/[dev]

# Install ckanext dependencies.
# Keep the versions in sync with ckan/Dockerfile in omdch-ckan-docker, so that CI tests what is deployed.
pip install -e git+https://github.com/ckan/ckanext-dcat.git@v2.4.6#egg=ckanext-dcat
pip install -r https://raw.githubusercontent.com/ckan/ckanext-dcat/v2.4.6/requirements.txt
pip install -e git+https://gitlab.liip.ch/odp_oev_schweiz/ckanext-harvest.git@c1e5b9ec2e0a4d32368c20b82e91479cd1c0b95f#egg=ckanext-harvest
pip install -e git+https://github.com/ckan/ckanext-scheming.git@de22cc4ecf091ef50cd473be2b6baa767c7ff2d4#egg=ckanext-scheming
pip install -e git+https://github.com/ckan/ckanext-fluent.git@eb5581ac952cd1d0d3ceac78b43adb97e7068895#egg=ckanext-fluent
pip install -r https://raw.githubusercontent.com/ckan/ckanext-fluent/eb5581ac952cd1d0d3ceac78b43adb97e7068895/requirements.txt
pip install -e git+https://github.com/ckan/ckanext-showcase.git@acc266564a2e905c4b37c50306a657aac972c9e4#egg=ckanext-showcase

# Replace default path to CKAN core config file with the one on the container
sed -i -e 's/use = config:.*/use = config:\/srv\/app\/src\/ckan\/test-core.ini/' /__w/ckanext-switzerland/ckanext-switzerland/test.ini

# Init db and re-enable required plugins
ckan -c /__w/ckanext-switzerland/ckanext-switzerland/test.ini db init
