#!/usr/bin/env bash

# The standards are registered explicitly below.
composer global config --no-plugins allow-plugins.dealerdirect/phpcodesniffer-composer-installer false
# Slevomat 7 removed the UnusedPrivateElements sniff used in phpcs.xml.
composer global require squizlabs/php_codesniffer 'slevomat/coding-standard:^6.4' sirbrillig/phpcs-variable-analysis
COMPOSER_HOME=$(composer config home)
export PATH="$COMPOSER_HOME/vendor/bin:$PATH"
phpcs --config-set ignore_warnings_on_exit 1
phpcs --config-set installed_paths "$COMPOSER_HOME/vendor/slevomat/coding-standard,$COMPOSER_HOME/vendor/sirbrillig/phpcs-variable-analysis"
