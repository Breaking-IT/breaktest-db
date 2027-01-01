Name: breaktest-db
Version: %{db_version}
Release: 1
Summary: BreakTest DB time-series database service
License: LicenseRef-Unknown
Source0: breaktest-db

%description
Standalone time-series database for performance tests and monitoring.

%install
install -Dm755 %{SOURCE0} %{buildroot}%{_bindir}/breaktest-db

%files
%{_bindir}/breaktest-db
