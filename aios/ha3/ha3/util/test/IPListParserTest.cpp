#include<unittest/unittest.h>
#include <ha3/common.h>
#include <ha3/isearch.h>
#include <ha3/util/Log.h>
#include <ha3/util/IPListParser.h>

using namespace std;

BEGIN_HA3_NAMESPACE(util);

class IPListParserTest : public TESTBASE {
public:
    IPListParserTest();
    ~IPListParserTest();
public:
    void setUp();
    void tearDown();
protected:
    HA3_LOG_DECLARE();
};

HA3_LOG_SETUP(util, IPListParserTest);


IPListParserTest::IPListParserTest() { 
}

IPListParserTest::~IPListParserTest() { 
}

void IPListParserTest::setUp() { 
    HA3_LOG(DEBUG, "setUp!");
}

void IPListParserTest::tearDown() { 
    HA3_LOG(DEBUG, "tearDown!");
}

TEST_F(IPListParserTest, testParseIPList) { 
    HA3_LOG(DEBUG, "Begin Test!");

    string ipListStr = ";;198.18.115.[123-130]; "
                       "198.18.114.26;"
                       "-198.18.115.126;"
                       "198.18.115.126;"
                       "198.18.115.125;"
                       "198.18.114.33";
    set<string> ipSet;
    map<string, set<string> > typedIpList;
    ASSERT_TRUE(IPListParser::parseIPList(ipListStr, ipSet, typedIpList));
    vector<string> ipList(ipSet.begin(), ipSet.end());
    ASSERT_EQ((size_t)9, ipList.size());
    ASSERT_EQ((size_t)0, typedIpList.size());
    ASSERT_EQ(string("198.18.114.26"), ipList[0]);
    ASSERT_EQ(string("198.18.114.33"), ipList[1]);
    ASSERT_EQ(string("198.18.115.123"), ipList[2]);
    ASSERT_EQ(string("198.18.115.124"), ipList[3]);
    ASSERT_EQ(string("198.18.115.125"), ipList[4]);
    ASSERT_EQ(string("198.18.115.127"), ipList[5]);
    ASSERT_EQ(string("198.18.115.128"), ipList[6]);
    ASSERT_EQ(string("198.18.115.129"), ipList[7]);
    ASSERT_EQ(string("198.18.115.130"), ipList[8]);
}

TEST_F(IPListParserTest, testParseIPListFail) {
    HA3_LOG(DEBUG, "Begin Test!");
#define TEST_PARSE_FAIL(ipListStr)                                      \
    {                                                                   \
        set<string> ipList;                                             \
        map<string, set<string> > typedIpList;                          \
        ASSERT_TRUE(!IPListParser::parseIPList(ipListStr, ipList, typedIpList)); \
    }

    TEST_PARSE_FAIL("10.555.12.55");
    TEST_PARSE_FAIL("198.18.114.[55]");
    TEST_PARSE_FAIL("aaax.250.12.55");
    TEST_PARSE_FAIL("198.18.114.[44-55");
    TEST_PARSE_FAIL("10.-250.12.[44-55]");
    TEST_PARSE_FAIL("198.18.114.[55-44]");
    TEST_PARSE_FAIL("10.250.12");
    TEST_PARSE_FAIL("198.18.114.2 3");
    TEST_PARSE_FAIL("10.250.12.2333");
    TEST_PARSE_FAIL("198.18.114.[55-aa]");
}

TEST_F(IPListParserTest, testParseIPListWithType) { 
    HA3_LOG(DEBUG, "Begin Test!");
    
    string ipListStr = "type1{198.18.114.33;;198.18.114.[30-35];-198.18.114.34}|"
                       "198.18.114.11|198.18.114.40|"
                       "type2{198.18.114.22}";
    set<string> ipSet;
    map<string, set<string> > typedIpList;
    ASSERT_TRUE(IPListParser::parseIPList(ipListStr, ipSet, typedIpList));
    
    vector<string> ipList(ipSet.begin(), ipSet.end());
    ASSERT_EQ((size_t)8, ipList.size());
    ASSERT_EQ(string("198.18.114.11"), ipList[0]);
    ASSERT_EQ(string("198.18.114.22"), ipList[1]);
    ASSERT_EQ(string("198.18.114.30"), ipList[2]);
    ASSERT_EQ(string("198.18.114.31"), ipList[3]);
    ASSERT_EQ(string("198.18.114.32"), ipList[4]);
    ASSERT_EQ(string("198.18.114.33"), ipList[5]);
    ASSERT_EQ(string("198.18.114.35"), ipList[6]);
    ASSERT_EQ(string("198.18.114.40"), ipList[7]);

    ASSERT_EQ((size_t)2, typedIpList.size());
    ASSERT_TRUE(typedIpList.find("type1") != typedIpList.end());
    vector<string> ipList2(typedIpList["type1"].begin(),
                           typedIpList["type1"].end());
    ASSERT_EQ((size_t)5, ipList2.size());
    ASSERT_EQ(string("198.18.114.30"), ipList2[0]);
    ASSERT_EQ(string("198.18.114.31"), ipList2[1]);
    ASSERT_EQ(string("198.18.114.32"), ipList2[2]);
    ASSERT_EQ(string("198.18.114.33"), ipList2[3]);
    ASSERT_EQ(string("198.18.114.35"), ipList2[4]);

    ASSERT_TRUE(typedIpList.find("type2") != typedIpList.end());
    vector<string> ipList3(typedIpList["type2"].begin(),
                           typedIpList["type2"].end());
    ASSERT_EQ((size_t)1, ipList3.size());
    ASSERT_EQ(string("198.18.114.22"), ipList3[0]);
}

TEST_F(IPListParserTest, testParseIPListFailWithType) {
    HA3_LOG(DEBUG, "Begin Test!");
#define TEST_PARSE_FAIL(ipListStr)                                      \
    {                                                                   \
        set<string> ipList;                                             \
        map<string, set<string> > typedIpList;                          \
        ASSERT_TRUE(!IPListParser::parseIPList(ipListStr, ipList, typedIpList)); \
    }

    TEST_PARSE_FAIL("xx{,{10.555.12.55}");
    TEST_PARSE_FAIL("xx{10.555.12.55");
    TEST_PARSE_FAIL("xx{198.18.114.22}xx");
}


END_HA3_NAMESPACE(util);

