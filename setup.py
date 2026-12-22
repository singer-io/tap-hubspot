#!/usr/bin/env python

from setuptools import find_packages, setup

setup(name='tap-hubspot',
      version='6.0.0',
      description='Singer.io tap for extracting data from the HubSpot API',
      author='Stitch',
      url='http://singer.io',
      classifiers=['Programming Language :: Python :: 3 :: Only'],
      py_modules=['tap_hubspot'],
      install_requires=[
          'singer-python==6.9.0',
          'requests==2.34.2',
          'backoff==2.2.1',
      ],
      extras_require= {
          'dev': [
              'pylint',
              'pytest',
              'coverage',
          ]
      },
      entry_points='''
          [console_scripts]
          tap-hubspot=tap_hubspot:main
      ''',
      packages=find_packages(),
      package_data = {
          'tap_hubspot': [
                "schemas/*.json",
                "schemas/shared/*.json"
              ]
      },
      include_package_data=True,
)
