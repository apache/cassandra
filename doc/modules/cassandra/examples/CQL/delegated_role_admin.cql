CREATE ROLE role_admin WITH LOGIN = true;
GRANT CREATE ON ALL ROLES TO role_admin;

-- Only needed to manage identities of roles that role_admin did not create
GRANT ALTER ON ALL ROLES TO role_admin;
GRANT DROP ON ALL ROLES TO role_admin;
