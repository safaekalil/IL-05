from common_stage3 import *
def main():
    s=session("IL05-Gold-inputs")
    try:
        tables={}
        for name,keys in [(LANG,["language"]),(LANG_REPO,["language","repo_name"])]:
            require(exists(s,name),"Gold obligatoire absent : "+name)
            tables[name]={"rows":validate(gold(s,name),keys,name),"columns":gold(s,name).columns}
        report("gold_inputs_report.json",{"status":"PASS","tables":tables})
        print("PASS: Gold inputs")
    finally:
        s.stop()
if __name__=="__main__": main()
