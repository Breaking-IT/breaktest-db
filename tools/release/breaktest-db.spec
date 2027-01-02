Name: breaktest-db
Version: %{db_version}
Release: 1
Summary: BreakTest DB time-series database service
License: Apache-2.0
Source0: breaktest-db
Source1: LICENSE
Source2: btdb
Source3: btdb-cli

%description
Standalone time-series database for performance tests and monitoring.

%install
install -Dm755 %{SOURCE0} %{buildroot}%{_bindir}/breaktest-db

install -Dm755 %{SOURCE2} %{buildroot}%{_bindir}/btdb
install -Dm755 %{SOURCE3} %{buildroot}%{_bindir}/btdb-cli
install -Dm644 %{SOURCE1} %{buildroot}%{_datadir}/licenses/%{name}/LICENSE

%files
%license %{_datadir}/licenses/%{name}/LICENSE
%{_bindir}/breaktest-db
%{_bindir}/btdb
%{_bindir}/btdb-cli
