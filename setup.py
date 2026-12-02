#!/usr/bin/env python

from setuptools import setup

setup(name='tap-hubspot',
      version='5.1.0',
      description='Singer.io tap for extracting data from the HubSpot API',
      author='Stitch',
      url='http://singer.io',
      classifiers=['Programming Language :: Python :: 3 :: Only'],
      py_modules=['tap_hubspot'],
      install_requires=[
          'attrs==16.3.0',
          'singer-python==5.15.0',
          'requests==2.34.2',
          # The Webhooks Journal download cap relies on its decompression limits.
          'urllib3>=2.6',
          'backoff==1.10.0',
      ],
      extras_require= {
          'dev': [
              'pylint',
              'nose',
          ]
      },
      entry_points='''
          [console_scripts]
          tap-hubspot=tap_hubspot:main
      ''',
      packages=['tap_hubspot'],
      package_data = {
          'tap_hubspot/schemas': [
                "schemas/*.json",
                "schemas/shared/*.json"
              ]
      },
      include_package_data=True,
)
