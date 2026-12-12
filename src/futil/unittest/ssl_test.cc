// Copyright (c) 2026 by Terry Greeniaus.
// All rights reserved.
#include "../ssl.h"
#include <tmock/tmock.h>

// Fake OpenSSL objects for the mocks to return.  Nothing dereferences them.
static const SSL_METHOD* const client_method = (const SSL_METHOD*)0x1000;
static const SSL_METHOD* const server_method = (const SSL_METHOD*)0x2000;
static SSL_CTX* const sslctx = (SSL_CTX*)0x3000;
static SSL* const ssl = (SSL*)0x4000;
static X509_VERIFY_PARAM* const param = (X509_VERIFY_PARAM*)0x5000;

// A tcp::socket for wrap().  SSL_set_fd() is mocked, and an fd of -1 keeps
// the socket's destructors from shutting down or closing anything.
static std::unique_ptr<tcp::socket>
make_socket()
{
    return std::make_unique<tcp::socket>(-1,net::ipv4::loopback_addr(1),
                                         net::ipv4::loopback_addr(2));
}

static void
expect_client_context()
{
    texpect("TLS_client_method",returns(client_method));
    texpect("SSL_CTX_new",want(meth,client_method),returns(sslctx));
    texpect("SSL_CTX_set_verify",want(ctx,sslctx),
            want(mode,SSL_VERIFY_PEER),want(callback,NULL));
    texpect("SSL_CTX_set_default_verify_paths",want(ctx,sslctx),returns(1));
}

static void
expect_server_context()
{
    texpect("TLS_server_method",returns(server_method));
    texpect("SSL_CTX_new",want(meth,server_method),returns(sslctx));
    texpect("SSL_CTX_use_certificate_chain_file",want(ctx,sslctx),
            want_str(file,"cert.pem"),returns(1));
    texpect("SSL_CTX_use_PrivateKey_file",want(ctx,sslctx),
            want_str(file,"key.pem"),want(type,SSL_FILETYPE_PEM),
            returns(1));
}

// A stream that was never in error sends a close_notify and frees its SSL.
static void
expect_stream_destroyed()
{
    texpect("SSL_shutdown",want(ssl,ssl),returns(1));
    texpect("SSL_free",want(ssl,ssl));
}

class tmock_test
{
    TMOCK_TEST(test_client_context)
    {
        expect_client_context();
        tcp::ssl::client_context ctx;
        tcheckpoint();
        TASSERT(ctx.sslctx == sslctx);
    }

    TMOCK_TEST(test_server_context)
    {
        expect_server_context();
        tcp::ssl::server_context ctx("cert.pem","key.pem");
        tcheckpoint();
        TASSERT(ctx.sslctx == sslctx);
    }

    TMOCK_TEST(test_client_context_null_ssl_ctx)
    {
        // Without a check, a NULL SSL_CTX goes on to SSL_CTX_set_verify(),
        // which segfaults in the real OpenSSL.
        texpect("TLS_client_method",returns(client_method));
        texpect("SSL_CTX_new",want(meth,client_method),returns(NULL));
        try
        {
            tcp::ssl::client_context ctx;
            TABORT("client_context didn't throw");
        }
        catch (const tcp::ssl::null_ssl_ctx_exception&)
        {
        }
    }

    TMOCK_TEST(test_server_context_null_ssl_ctx)
    {
        // Without a check, a NULL SSL_CTX goes on to
        // SSL_CTX_use_certificate_chain_file(), which fails in the real
        // OpenSSL, and server_context calls kabort() as if the certificate
        // chain were bad.
        texpect("TLS_server_method",returns(server_method));
        texpect("SSL_CTX_new",want(meth,server_method),returns(NULL));
        try
        {
            tcp::ssl::server_context ctx("cert.pem","key.pem");
            TABORT("server_context didn't throw");
        }
        catch (const tcp::ssl::null_ssl_ctx_exception&)
        {
        }
    }

    TMOCK_TEST(test_client_wrap_dns_name)
    {
        expect_client_context();
        tcp::ssl::client_context ctx;
        tcheckpoint();

        // A DNS name: sent for SNI, and the certificate must match it.
        texpect("SSL_new",want(ctx,sslctx),returns(ssl));
        texpect("SSL_set_fd",want(ssl,ssl),want(fd,-1),returns(1));
        texpect("SSL_ctrl",want(ssl,ssl),
                want(cmd,SSL_CTRL_SET_TLSEXT_HOSTNAME),
                want(larg,TLSEXT_NAMETYPE_host_name),
                want_str(parg,"cloud.test"),returns(1));
        texpect("SSL_get0_param",want(ssl,ssl),returns(param));
        texpect("X509_VERIFY_PARAM_set1_ip_asc",want(param,param),
                want_str(ipasc,"cloud.test"),returns(0));
        texpect("X509_VERIFY_PARAM_set1_host",want(param,param),
                want_str(name,"cloud.test"),want(namelen,0),returns(1));
        texpect("SSL_connect",want(ssl,ssl),returns(1));
        auto st = ctx.wrap(make_socket(),"cloud.test");
        tcheckpoint();
        TASSERT(st->cSSL == ssl);

        expect_stream_destroyed();
        st.reset();
        tcheckpoint();
    }

    TMOCK_TEST_EXPECT_FAILURE_SHOULD_PASS(test_client_wrap_ip_address)
    {
        expect_client_context();
        tcp::ssl::client_context ctx;
        tcheckpoint();

        // An IP address: the certificate must match it, and it isn't sent
        // for SNI, since RFC 6066 doesn't allow IP addresses there.
        texpect("SSL_new",want(ctx,sslctx),returns(ssl));
        texpect("SSL_set_fd",want(ssl,ssl),want(fd,-1),returns(1));
        texpect("SSL_get0_param",want(ssl,ssl),returns(param));
        texpect("X509_VERIFY_PARAM_set1_ip_asc",want(param,param),
                want_str(ipasc,"192.0.2.1"),returns(1));
        texpect("SSL_connect",want(ssl,ssl),returns(1));
        auto st = ctx.wrap(make_socket(),"192.0.2.1");
        tcheckpoint();
        TASSERT(st->cSSL == ssl);

        expect_stream_destroyed();
        st.reset();
        tcheckpoint();
    }

    TMOCK_TEST(test_server_wrap)
    {
        expect_server_context();
        tcp::ssl::server_context ctx("cert.pem","key.pem");
        tcheckpoint();

        texpect("SSL_new",want(ctx,sslctx),returns(ssl));
        texpect("SSL_set_fd",want(ssl,ssl),want(fd,-1),returns(1));
        texpect("SSL_accept",want(ssl,ssl),returns(1));
        auto st = ctx.wrap(make_socket());
        tcheckpoint();
        TASSERT(st->cSSL == ssl);

        expect_stream_destroyed();
        st.reset();
        tcheckpoint();
    }

    TMOCK_TEST(test_client_wrap_frees_ssl_on_error)
    {
        expect_client_context();
        tcp::ssl::client_context ctx;
        tcheckpoint();

        // A failed handshake throws, and the SSL must be freed.
        texpect("SSL_new",want(ctx,sslctx),returns(ssl));
        texpect("SSL_set_fd",want(ssl,ssl),want(fd,-1),returns(1));
        texpect("SSL_ctrl",want(ssl,ssl),
                want(cmd,SSL_CTRL_SET_TLSEXT_HOSTNAME),
                want_str(parg,"cloud.test"),returns(1));
        texpect("SSL_get0_param",want(ssl,ssl),returns(param));
        texpect("X509_VERIFY_PARAM_set1_ip_asc",want(param,param),
                want_str(ipasc,"cloud.test"),returns(0));
        texpect("X509_VERIFY_PARAM_set1_host",want(param,param),
                want_str(name,"cloud.test"),returns(1));
        texpect("SSL_connect",want(ssl,ssl),returns(-1));
        texpect("SSL_get_error",want(ssl,ssl),want(ret_code,-1),
                returns(SSL_ERROR_SSL));
        texpect("SSL_free",want(ssl,ssl));
        try
        {
            ctx.wrap(make_socket(),"cloud.test");
            TABORT("wrap() didn't throw");
        }
        catch (const tcp::ssl::ssl_error_exception& e)
        {
            TASSERT(e.ssl_error == SSL_ERROR_SSL);
        }
        tcheckpoint();
    }

    TMOCK_TEST(test_server_wrap_frees_ssl_on_error)
    {
        expect_server_context();
        tcp::ssl::server_context ctx("cert.pem","key.pem");
        tcheckpoint();

        // A failed handshake throws, and the SSL must be freed.
        texpect("SSL_new",want(ctx,sslctx),returns(ssl));
        texpect("SSL_set_fd",want(ssl,ssl),want(fd,-1),returns(1));
        texpect("SSL_accept",want(ssl,ssl),returns(-1));
        texpect("SSL_get_error",want(ssl,ssl),want(ret_code,-1),
                returns(SSL_ERROR_SYSCALL));
        texpect("SSL_free",want(ssl,ssl));
        try
        {
            ctx.wrap(make_socket());
            TABORT("wrap() didn't throw");
        }
        catch (const tcp::ssl::ssl_error_exception& e)
        {
            TASSERT(e.ssl_error == SSL_ERROR_SYSCALL);
        }
        tcheckpoint();
    }
};

TMOCK_MAIN();
