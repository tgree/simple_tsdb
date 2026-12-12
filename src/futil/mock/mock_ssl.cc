// Copyright (c) 2026 by Terry Greeniaus.
// All rights reserved.
//
// Mocks of the OpenSSL functions that futil/ssl.h's contexts and streams
// call.  A test links this instead of libssl and libcrypto.  The OpenSSL
// headers declare these functions extern "C", so the definitions get C
// linkage, and the compiler checks them against OpenSSL's own declarations.
#include <tmock/tmock.h>
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/x509_vfy.h>

const SSL_METHOD*
TLS_client_method(void)
{
    return (const SSL_METHOD*)mock("TLS_client_method");
}

const SSL_METHOD*
TLS_server_method(void)
{
    return (const SSL_METHOD*)mock("TLS_server_method");
}

SSL_CTX*
SSL_CTX_new(const SSL_METHOD* meth)
{
    return (SSL_CTX*)mock("SSL_CTX_new",meth);
}

void
SSL_CTX_set_verify(SSL_CTX* ctx, int mode, SSL_verify_cb callback)
{
    mock("SSL_CTX_set_verify",ctx,mode,callback);
}

int
SSL_CTX_set_default_verify_paths(SSL_CTX* ctx)
{
    return (int)mock("SSL_CTX_set_default_verify_paths",ctx);
}

int
SSL_CTX_use_certificate_chain_file(SSL_CTX* ctx, const char* file)
{
    return (int)mock("SSL_CTX_use_certificate_chain_file",ctx,file);
}

int
SSL_CTX_use_PrivateKey_file(SSL_CTX* ctx, const char* file, int type)
{
    return (int)mock("SSL_CTX_use_PrivateKey_file",ctx,file,type);
}

void
ERR_print_errors_fp(FILE* fp)
{
    mock("ERR_print_errors_fp",fp);
}

SSL*
SSL_new(SSL_CTX* ctx)
{
    return (SSL*)mock("SSL_new",ctx);
}

void
SSL_free(SSL* ssl)
{
    mock("SSL_free",ssl);
}

int
SSL_set_fd(SSL* ssl, int fd)
{
    return (int)mock("SSL_set_fd",ssl,fd);
}

long
SSL_ctrl(SSL* ssl, int cmd, long larg, void* parg)
{
    // SSL_set_tlsext_host_name() is a macro that calls this.
    return (long)mock("SSL_ctrl",ssl,cmd,larg,parg);
}

X509_VERIFY_PARAM*
SSL_get0_param(SSL* ssl)
{
    return (X509_VERIFY_PARAM*)mock("SSL_get0_param",ssl);
}

int
X509_VERIFY_PARAM_set1_ip_asc(X509_VERIFY_PARAM* param, const char* ipasc)
{
    return (int)mock("X509_VERIFY_PARAM_set1_ip_asc",param,ipasc);
}

int
X509_VERIFY_PARAM_set1_host(X509_VERIFY_PARAM* param, const char* name,
    size_t namelen)
{
    return (int)mock("X509_VERIFY_PARAM_set1_host",param,name,namelen);
}

int
SSL_connect(SSL* ssl)
{
    return (int)mock("SSL_connect",ssl);
}

int
SSL_accept(SSL* ssl)
{
    return (int)mock("SSL_accept",ssl);
}

int
SSL_get_error(const SSL* ssl, int ret_code)
{
    return (int)mock("SSL_get_error",ssl,ret_code);
}

int
SSL_shutdown(SSL* ssl)
{
    return (int)mock("SSL_shutdown",ssl);
}

int
SSL_read(SSL* ssl, void* buf, int num)
{
    return (int)mock("SSL_read",ssl,buf,num);
}

int
SSL_write(SSL* ssl, const void* buf, int num)
{
    return (int)mock("SSL_write",ssl,buf,num);
}
