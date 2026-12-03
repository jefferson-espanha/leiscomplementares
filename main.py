import os
import base64
import io
import re
import unicodedata
import uuid

import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
from nicegui import ui

RAW_DATABASE_URL = os.environ.get('DATABASE_URL') or os.environ.get('NEON_DATABASE_URL', '')

DATABASE_URL = RAW_DATABASE_URL

PORT = int(os.environ.get('PORT', 8080))

EMBEDDED_TSV_B64 = (
    'TGVpIENvbXBsZW1lbnRhcglEYXRhCUFzc3VudG8JUHJvbXVsZ2HDp8OjbwlPYnM6CURpZ2l0YWxpemFkb3MNCjMyMAkyMi8wMy8x'
    'OAlBdXRvcml6YSBvIENoZWZlIGRvIFBvZGVyIEV4ZWN1dGl2byBhIENyaWFyIENhcmdvcyBkZSBQcm92aW1lbnRvIEVmZXRpdm8g'
    'ZSBEw6Egb3V0cmFzIFByb3ZpZMOqbmNpYXMJUHJlZmVpdHVyYSBNdW5pY2lwYWwgZGUgRnJhbmNpc2NvIE1vcmF0bwlBdXTDs2dy'
    'YWZvIDE1LzIwMTgJTGVpIENvbXBsZW1lbnRhciAzMjAtMjAxOC5wZGYNCjMyMQkyMi8wMy8xOAlBbHRlcmEgRGlzcG9zaXRpdm9z'
    'IGRhIExlaSBDb21wbGVtZW50YXIgTsK6IDE0NC8yMDA1IOKAkyBFc3RhdHV0byBkbyBNYWdpc3TDqXJpbyBQw7pibGljbyBlIFBs'
    'YW5vIGRlIENhcnJlaXJhIOKApiBFZHVjYcOnw6NvCVByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZyYW5jaXNjbyBNb3JhdG8JQXV0'
    'w7NncmFmbyAxNi8yMDE4CUxlaSBDb21wbGVtZW50YXIgMzIxLTIwMTgucGRmDQozMjIJMDcvMDUvMTgJQWx0ZXJhIERpc3Bvc2l0'
    'aXZvcyBkYSBMZWkgQ29tcGxlbWVudGFyIE7CuiAxNDQvMjAwNSDigJMgRXN0YXR1dG8gZG8gTWFnaXN0w6lyaW8gUMO6YmxpY28g'
    'ZSBQbGFubyBkZeKApiBFZHVjYcOnw6NvIOKAkyBSRUFKVVNURQlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9y'
    'YXRvCUF1dMOzZ3JhZm8gMjIvMjAxOAlMZWkgQ29tcGxlbWVudGFyIDMyMi0yMDE4LnBkZg0KMzIzCTA3LzA1LzE4CUNvbmNlZGUg'
    'UmVhanVzdGUgU2FsYXJpYWwgYW9zIFNlcnZpZG9yZXMgTXVuaWNpcGFpcwlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lz'
    'Y28gTW9yYXRvCUF1dMOzZ3JhZm8gMjMvMjAxOAlMZWkgQ29tcGxlbWVudGFyIDMyMy0yMDE4LnBkZg0KMzI0CTA3LzA2LzE4CUFs'
    'dGVyYSBBbmV4byBJSSBkYSBMZWkgQ29tcGxlbWVudGFyIDI3Ni8yMDEyCVByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZyYW5jaXNj'
    'byBNb3JhdG8JQXV0w7NncmFmbyAyOC8yMDE4CUxlaSBDb21wbGVtZW50YXIgMzI0LTIwMTgucGRmDQozMjUJMjUvMDYvMTgJRMOh'
    'IE5vdmEgUmVkYcOnw6NvIGFvcyBEaXNwb3NpdGl2b3MgZGEgTGVpIENvbXBsZW1lbnRhciBOwrogMjM5LzIwMTAgLCBkZSAyMiBk'
    'ZSBPdXR1YnJvIGRlIDIwMTAg4oCTIE1FSQlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9yYXRvCUF1dMOzZ3Jh'
    'Zm8gMzMvMjAxOAlMZWkgQ29tcGxlbWVudGFyIDMyNS0yMDE4LnBkZg0KMzI2CTI4LzA4LzE4CURpc3DDtWUgU29icmU6IFBhcmNl'
    'bGFtZW50byBkbyBTb2xvIG5hIE1vZGFsaWRhZGUgRGVzZG9icm8gZSBkYSBzdWEgUmV2ZXJzw6NvIHBvciBSZW1lbWJyYW1lbnRv'
    'CVByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZyYW5jaXNjbyBNb3JhdG8JQXV0w7NncmFmbyAzNC8yMDE4CUxlaSAzMjYtMjAxOC5w'
    'ZGYNCjMyNwkyOC8wOC8xOAlBZGVxdWHDp8OjbyBkZSBWYWxvcmVzIOKAkyBOw6NvIGFqdWl6YW1lbnRvIOKAkyBFeGVjdcOnw6Nv'
    'IEZpc2NhbAlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9yYXRvCUF1dMOzZ3JhZm8gMzcvMjAxOAlMZWkgQ29t'
    'cGxlbWVudGFyIDMyNy0yMDE4LnBkZg0KMzI4CTIyLzExLzE4CUTDoSBub3ZhIHJlZGHDp8OjbyBhbyBhcnRpZ28gMTcyIGFvIGFy'
    'dGlnbyAxNzYg4oCTIHRvZG9zIGRvIExlaSBDb21wbGVtZW50YXIgbsK6NTEvOTcg4oCTIEPDk0RJR08gVFJJQlVUw4FSSU8gTVVO'
    'SUNJUEFMIOKAkyAoUGFyY2VsYW1lbnRvIGRlIGTDqWJpdG9zKQlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9y'
    'YXRvCUF1dMOzZ3JhZm8gNTUvMjAxOAlMZWkgQ29tcGxlbWVudGFyIDMyOC0yMDE4LnBkZg0KMzI5CTEyLzEyLzE4CUNPTkNVUlNP'
    'CVByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZyYW5jaXNjbyBNb3JhdG8JQXV0w7NncmFmbyA2NC8yMDE4CUxlaSBDb21wbGVtZW50'
    'YXIgMzI5LTIwMTgucGRmDQozMzAJMjYvMTIvMTgJSW5jbHVpIFN1Yml0ZW0gbmEgVGFiZWxhIG7CuiAxLCBjb25zdGFudGUgZGEg'
    'TGVpIENvbXBsZW1lbnRhciBOwrogMzE0LzIwMTcJUHJlZmVpdHVyYSBNdW5pY2lwYWwgZGUgRnJhbmNpc2NvIE1vcmF0bwlBdXTD'
    's2dyYWZvIDY3LzIwMTgJTGVpIENvbXBsZW1lbnRhciAzMzAtMjAxOC5wZGYNCjMzMQkyMS8wMi8xOQlDcmlhw6fDo28gZGUgQ2Fy'
    'Z29zIOKAkyBSZXZvZ2EgTC5DLiAzMjkvMjAxOAlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9yYXRvCS0JTGVp'
    'IENvbXBsZW1lbnRhciAzMzEtMjAxOS5wZGYNCjMzMgkyMi8wNC8xOQlSRUFKVVNURSBTQUxBUklBTCDigJMgU0VSVklET1JFUyBQ'
    'UkVGRUlUVVJBCVByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZyYW5jaXNjbyBNb3JhdG8JLQlMZWkgQ29tcGxlbWVudGFyIDMzMi0y'
    'MDE5LnBkZg0KMzMzCTI4LzA1LzE5CUNyaWHDp8OjbyBkZSBDYXJnb3Mg4oCTIEFHRU5URSBERUZFU0EgQ0lWSUwJUHJlZmVpdHVy'
    'YSBNdW5pY2lwYWwgZGUgRnJhbmNpc2NvIE1vcmF0bwktCUxlaSBDb21wbGVtZW50YXIgMzMzLTIwMTkucGRmDQozMzQJMDkvMDgv'
    'MTkJQWNyZXNjZW50YSBlIEFsdGVyYSBEaXNwb3NpdGl2b3MgZGEgTGVpIENvbXAuIDE0NC8yMDA1IOKAkyBFc3RhdHV0byBkbyBN'
    'YWdpc3TDqXJpbyBQw7pibGljbyBNdW4uIC0gQVJURVMg4oCTIEVELiBGw41TSUNBCVByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZy'
    'YW5jaXNjbyBNb3JhdG8JLQlMZWkgQ29tcGxlbWVudGFyIDMzNC0yMDE5LnBkZg0KMzM1CTI4LzA4LzE5CUNyaWHDp8OjbyBkZSBj'
    'YXJnb3Mg4oCTIENBTUFSQQlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9yYXRvCS0JTGVpIENvbXBlbGVtZW50'
    'YXIgMzM1LTIwMTkucGRmDQozMzYJMTkvMDkvMTkJTU9CSUxJREFERSBVUkJBTkEJUHJlZmVpdHVyYSBNdW5pY2lwYWwgZGUgRnJh'
    'bmNpc2NvIE1vcmF0bwktCUxlaSBDb21wbGVtZW50YXIgMzM2LTIwMTkucGRmDQozMzcJMDQvMTAvMTkJRXh0aW7Dp8OjbyBkZSBD'
    'YXJnb3Mgbm8gcXVhZHJvIGRlIGZ1bmNpb27DoXJpb3MgZGEgQ8OibWFyYQlQcmVmZWl0dXJhIE11bmljaXBhbCBkZSBGcmFuY2lz'
    'Y28gTW9yYXRvCS0JTGVpIENvbXBsZW1lbnRhciAzMzctMjAxOS5wZGYNCjMzOAkwOS8wNC8xOQlQTEFOTyBESVJFVE9SCVByZWZl'
    'aXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDMzOC0yMDIwLnBkZg0KMzM5CTI0LzA4LzIwCVJlZ3VsYW1lbnRhw6fDo28gZGEgY29t'
    'cGVuc2HDp8OjbyBkZSBkw6liaXRvcyBUcmlidXTDoXJpb3MgZSBuw6NvIHRyaWJ1dMOhcmlvcyBleGlnw612ZWlzIGRlIHN1amVp'
    'dG8gcGFzc2l2byAtIFBlbGEgRmF6ZW5kYSBQw7pibGljYQlQcmVmZWl0dXJhCS0JTGVpIENvbXBlbGVtbnRhciAzMzktMjAyMC5w'
    'ZGYNCjM0MAkyNy8wOC8yMAlBbHRlcmHDp8OjbyBkYSBOb21lbmNsYXR1cmEgZG8gY2FyZ28gZGUgQ29vcmRlbmFkb3IgZGEgc2Vj'
    'cmV0w6FyaWEgZGUgTmVnw7NjaW9zIEp1csOtZGljb3MJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgIDM0MC0yMDIwLnBk'
    'Zg0KMzQxCTEyLzAxLzIxCUNyaWHDp8OjbyBkZSBDYXJnbyDigJMgYXV0b3JpYTogUG9kZXIgTGVnaXNsYXRpdm8gKEPDom1hcmEp'
    'CVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM0MS0yMDIxLnBkZg0KMzQyCTE4LzAzLzIxCVJlY2ViZXIgUmVjZWl0YXMg'
    'ZSBUcmlidXRvcyBwb3IgbWVpbyBkZSBDQVJUw4NPIERFIENSw4lESVRPIEUgREUgRMOJQklUTyDigJMgQ29udHJhdGFyIG9wZXJh'
    'ZG9yZXMgcXVlIGZvcm5lw6dhbSDigKYg4oCmCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM0Mi0yMDIxLlBERg0KMzQz'
    'CTA3LzA0LzIxCUV4dGluw6fDo28gZGUgQ2FyZ28gZW0gQ29taXNzw6NvIOKAkyBFbmZlcm1laXJvIOKAkyBTQU1FCVByZWZlaXR1'
    'cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM0My0yMDIxLlBERg0KMzQ0CTE5LzA1LzIxCUluc3RpdHVpIG8gUHJvZ3JhbWEgZGUgUGFy'
    'Y2VyaWFzIHDDumJsaWNvLXByaXZhZGFzIG5vIE11bmljw61waW8gZGUgRnJhbmNpc2NvIE1vcmF0byBlIGTDoSBvdXRyYXMgcHJv'
    'dmlkw6puY2lhcyDigJMgUFBQCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM0NC0yMDIxLlBERg0KMzQ1CTE0LzA3LzIx'
    'CUluc3RpdHVpIG5vIE11bmljw61waW8gYSBUYXhhIHBlbGEgdXRpbGl6YcOnw6NvIGVmZXRpdmEgb3UgcG90ZW5jaWFsIGRvIHNl'
    'cnZpw6dvIHDDumJsaWNvIGRlIG1hbmVqbyBkZSByZXPDrWR1b3Mgc8OzbGlkb3MgdXJiYW5vcyDigJMgVEFYQSBERSBMSVhPCVBy'
    'ZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM0NS0yMDIxLnBkZg0KMzQ2CTAyLzA5LzIxCUTDoSBub3ZhIHJlZGHDp8OjbyBh'
    'byBBcnQuIDHCuiwgZGEgTGVpIENvbXBsZW1lbnRhciBuwrogNzEsIGRlIDIxIGRlIG5vdmVtYnJvIGRlIDIwMDAg4oCTIFVGTS9G'
    'TQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNDYtMjAyMS5wZGYNCjM0NwkyMS8xMC8yMQlBbHRlcmEgTGVpIENvbXBs'
    'ZW1lbnRhciAxNDQvMjAwNSDigJMgTWFnaXN0w6lyaW8gZSBQbGFubyBkZSBDYXJyZWlyYSBlIGRlIFJlbXVuZXJhw6fDo28uIFBJ'
    'U08JUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgMzQ3LTIwMjEucGRmDQozNDgJMjcvMTAvMjEJQ29uY2VkZSBSZWFqdXN0'
    'ZSBTYWxhcmlhbCBhb3MgU2Vydmlkb3JlcwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNDgtMjAyMS5wZGYNCjM0OQkw'
    'NC8xMS8yMQlBbHRlcmHDp8OjbyBkbyBBcnRpZ28gNsK6IGRhIExlaSBDb21wbGVtZW50YXIgbsK6IDM0NS8yMDIxIGUgQXV0b3Jp'
    'emHDp8OjbyBwYXJhIGEgQ2VsZWJyYcOnw6NvIGRlIGNvbnbDqm5pbyBjb20gYSBTQUJFU1AJUHJlZmVpdHVyYQktCUxlaSBDb21w'
    'bGVtZW50YXIgMzQ5LTIwMjEucGRmDQozNTAJMDEvMTIvMjEJRMOhIG5vdmEgcmVkYcOnw6NvIGFvcyBkaXNwb3NpdGl2b3MgZG8g'
    'QXJ0LiAxMzIsIGRhIExlaSBDb21wbGVtZW50YXIgbsK6IDE0NCwgZGUgMjggZGUgZGV6ZW1icm8gZGUgMjAwNQlQcmVmZWl0dXJh'
    'CS0JTGVpIENvbXBsZW1lbnRhciAzNTAtMjAyMS5wZGYNCjM1MQkyMS8xMi8yMQlEw6Egbm92YSByZWRhw6fDo28gYW8gUGFyw6Fn'
    'cmFmbyAxwrogZG8gQXJ0LiAxMzIsIGRhIExlaSBDb21wbGVtZW50YXIgbsK6IDE0NCwgZGUgMjggZGUgZGV6ZW1icm8gZGUgMjAw'
    'NQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNTEtMjAyMS5wZGYNCjM1MgkxMy8wMS8yMglDcmlhw6fDo28gZGUgQ2Fy'
    'Z29zIGNvbSBzdWFzIHJlc3BlY3RpdmFzIGZ1bsOnw7VlcyBlIGFsdGVyYSByZWRhw6fDo28gZG8gYW5leG8gVkkgZGEgTGVpIENv'
    'bXBsZW1lbnRhciBuwrogMjkyLzIwMTQg4oCTIEPDgk1BUkEJUHJlZmVpdHVyYQktCUxlaSBjb21wbGVtZW50YXIgMzUyLTIwMjIu'
    'cGRmDQozNTMJMDkvMDIvMjIJQXMgRnVuw6fDtWVzLUF0aXZpZGFkZXMgZG8gTWFnaXN0w6lyaW8sIHByaXZhdGl2YXMgZGUgc2Vy'
    'dmlkb3JlcyBww7pibGljb3MgZWZldGl2b3MgZG8gTWFnaXN0w6lyaW8gUMO6YmxpY28gTXVuaWNpcGFsCVByZWZlaXR1cmEJLQlM'
    'ZWkgQ29tcGxlbWVudGFyIDM1My0yMDIyLnBkZg0KMzU0CTI1LzAyLzIyCUVTVFJVVFVSQSBPUkdBTklaQUNJT05BTCDigJMgU0FN'
    'RSAtCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM1NC0yMDIyLnBkZg0KMzU1CTI1LzAyLzIyCUVTVFJVVFVSQSBET1Mg'
    'Q0FSR09TIERFIFBST1ZJTUVOVE8gRU0gQ09NSVNTw4NPIOKAkyBTQU1FCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM1'
    'NS0yMDIyLnBkZg0KMzU2CTI1LzAyLzIyCUFTIEZVTsOHw5VFUyBHUkFUSUZJQ0FEQVMgUFJJVkFUSVZBUyBERSBTRVJWLiBQw5pC'
    'TElDT1MgRUZFVElWT1Mg4oCTIFNBTUUJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgMzU2LTIwMjIucGRmDQozNTcJMjUv'
    'MDIvMjIJQVMgRlVOw4fDlUVTIEdSQVRJRklDQURBUyBQUklWQVRJVkFTIERFIFNFUlYuIFDDmkJMSUNPUyBFRkVUSVZPUyDigJMg'
    'UFJFRkVJVFVSQQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNTctMjAyMi5wZGYNCjM1OAkyNS8wMi8yMglBUyBGVU7D'
    'h8OVRVMgREUgQ09ORklBTsOHQSBQUklWQVRJVkFTIERFIFNFUlYuIEVGRVRJVk9TIOKAkyBQUkVGRUlUVVJBCVByZWZlaXR1cmEJ'
    'LQlMZWkgQ29tcGxlbWVudGFyIDM1OC0yMDIyLnBkZg0KMzU5CTI1LzAyLzIyCVJFR0lNRSBFU1BFQ0lBTCBET1MgQ0FSR09TIERF'
    'IFBST1ZJTUVOVE8gRU0gQ09NSVNTw4NPIOKAkyBQUkVGRUlUVVJBCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM1OS0y'
    'MDIyLnBkZg0KMzYwCTI1LzAyLzIyCUVTVFJVVFVSQSBPUkdBTklaQUNJT05BTCBEQSBQUkVGRUlUVVJBCVByZWZlaXR1cmEJLQlM'
    'ZWkgQ29tcGxlbWVudGFyIDM2MC0yMDIyLnBkZg0KMzYxCTI1LzAyLzIyCUEgRVNUUlVUVVJBIERPUyBDQVJHT1MgREUgUFJPVklN'
    'RU5UTyBFTSBDT01JU1PDg08g4oCTIFBSRUZFSVRVUkEJUHJlZmVpdHVyYQktCUxlaSBDb21wZWxtZW50YXIgMzYxLTIwMjIucGRm'
    'DQozNjIJMjUvMDIvMjIJQSBDUklBw4fDg08gREUgQ0FSR09TIERFIEdVQVJEQSBDSVZJTCBNVU5JQ0lQQUwg4oCTIEdDTQlQcmVm'
    'ZWl0dXJhCS0JMzYyLTIwMjIucGRmDQozNjMJMjkvMDMvMjIJQWx0ZXJhIEFuZXhvIEkgZGEgTGVpIENvbXBsZW1lbnRhciAyNzYg'
    '4oCTIFBsYW5vIGRvcyBTZXJ2aWRvcmVzIFDDumJsaWNvcyBNdW5pY2lwYWlzIOKAkyBQQUpFTQlQcmVmZWl0dXJhCS0JTGVpIENv'
    'bXBsZW1lbnRhciAzNjMtMjAyMi5wZGYNCjM2NAkxMS8wNC8yMglBbHRlcmEgZGlzcG9zaXRpdm9zIGRhIExlaSBDb21wbGVtZW50'
    'YXIgMTQ0LzIwMDUg4oCTIChKb3JuYWRhIGUgRXNjYWxhIGRlIFZlbmNpbWVudG9zKSBQSVNPCVByZWZlaXR1cmEJLQlMZWkgQ29t'
    'cGxlbWVudGFyIDM2NC0yMDIyLnBkZg0KMzY1CTExLzA0LzIyCUEgY3JpYcOnw6NvIGRvIFBSw4pNSU8gREUgVkFMT1JJWkHDh8OD'
    'TyBhbyBQcm9maXNzaW9uYWwgZGEgRWR1Y2HDp8OjbyBEZXN0aW5hZG8sIGV4Y2x1c2l2YW1lbnRlLCBhb3MgcHJvZmlzc2lvbmFp'
    'cyBkbyBRdWFkcm8gZGUgQXBvaW8g4oCTIEVEVUNBw4fDg08JUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgMzY1LTIwMjIu'
    'cGRmDQozNjYJMDQvMDUvMjIJQ3JpYcOnw6NvIGRlIENhcmdvIGRlIEVuZmVybWVpcm8gZG8gUHJvZ3JhbWEgU2HDumRlIGRhIEZh'
    'bcOtbGlhIOKAkyBQU0YgZG8gU2VydmnDp28gZGUgQXNzaXN0w6puY2lhIE3DqWRpY2EgZGUgRnJhbmNpc2NvIE1vcmF0byDigJMg'
    'U0FNRQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNjYtMjAyMi5wZGYNCjM2NwkwNC8wNS8yMglBbHRlcmEgYSBMZWkg'
    'Q29tcGxlbWVudGFyIG7CuiA0OS85MSwgZGUgMjAgZGUgb3V0dWJybyBkZSAxOTk3LCBlIFJldm9nYSBEaXNwb3NpdGl2byBkYSBM'
    'ZWkgQ29tcGxlbWVudGFyIG7CuiA5MC8yMDAyCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM2Ny0yMDIyLnBkZg0KMzY4'
    'CTA0LzA1LzIyCUVzdGFiZWxlY2UgYSBEQVRBIEJBU0UgcGFyYSBvIFJlYWp1c3RlIGFudWFsIGRvcyBWZW5jaW1lbnRvcyBkb3Mg'
    'U2Vydmlkb3JlcyBQw7pibGljb3MgZGUgRnJhbmNpc2NvIE1vcmF0bwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNjgt'
    'MjAyMi5wZGYNCjM2OQkxOS8wNS8yMglBbHRlcmEgZGlzcG9zaXRpdm9zIGRhIExlaSBDb21wbGVtZW50YXIgMTQ0LzIwMDUg4oCT'
    'IChKb3JuYWRhIGUgRXNjYWxhIGRlIFZlbmNpbWVudG9zKSBQSVNPCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM2OS0y'
    'MDIyLnBkZg0KMzcwCTA2LzA2LzIyCURpc3DDtWUgc29icmU6IENyaWHDp8OjbyBkZSAyIGNhcmdvcyBkZSBFbmZlcm1laXJvcyBw'
    'c2YgZSA0IGNhcmdvcyBkZSBGYXJtYWPDqnV0aWNvcyDigJMgU0FNRQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNzAt'
    'MjAyMi5wZGYNCjM3MQkxNS8wNy8yMglDcmlhw6fDo28gZGUgQ2FyZ29zIGUgVmFnYXMgZGUgUHJvdmltZW50byBFZmV0aXZvIGUg'
    'RMOhIG91dHJhcyBQcm92aWTDqm5jaWFzCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM3MS0yMDIyLnBkZg0KMzcyCTE1'
    'LzA3LzIyCUNyaWHDp8OjbyBkZSAzIGNhcmdvcyBkZSBvZmljaWFpcyBBZG0sIDQgY2FyZ29zIGRlIE1lZGljb3MsIDQgY2FyZ29z'
    'IGRlIFRlcmFwZXV0YXMsIDIgY2FyZ29zIGRlIEZhcm1hY8OqdXRpY29zIOKAkyBTQU1FL0ZNCVByZWZlaXR1cmEJLQlMZWkgQ29t'
    'cGxlbWVudGFyIDM3Mi0yMDIyLnBkZg0KMzczCTE4LzA4LzIyCVJldm9nYSBlIEFjcmVzY2UgRGlzcG9zaXRpdm9zIGRhIExlaSBD'
    'b21wbGVtZW50YXIgbsK6IDI3NywgZGUgMDQgZGUgYWJyaWwgZGUgMjAxMglQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAz'
    'NzMtMjAyMi5wZGYNCjM3NAkxOS8wOC8yMglBbHRlcmEgbyBhbmV4byBJSSBkYSBMZWkgQ29tcGxlbWVudGFyIDM2Mi8yMDIyIOKA'
    'kyBRdWUgRGlzcMO1ZSBzb2JyZSBhIENyaWHDp8OjbyBkZSBDYXJnb3MgZGUgR3VhcmRhIENpdmlsIE11bmljaXBhbAlQcmVmZWl0'
    'dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNzQtMjAyMi5wZGYNCjM3NQkyMS8wOS8yMglBbHRlcmEgbyBhbmV4byBJSSBkYSBMZWkg'
    'Q29tcGxlbWVudGFyIDM2Mi8yMDIyIOKAkyBRdWUgRGlzcMO1ZSBzb2JyZSBhIENyaWHDp8OjbyBkZSBDYXJnb3MgZGUgR3VhcmRh'
    'IENpdmlsIE11bmljaXBhbAlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNzUtMjAyMi5wZGYNCjM3NgkwNS8xMC8yMglD'
    'w5NESUdPIERFIE9CUkFTIEUgRURJRklDQcOHw5VFUyBETyBNVU5JQ8ONUElPIERFIEZSQU5DSVNDTyBNT1JBVE8JUHJlZmVpdHVy'
    'YQktCUxlaSBDb21wbGVtZW50YXIgMzc2LTIwMjIucGRmDQozNzcJMjAvMTAvMjIJRGlzcMO1ZSBzb2JyZSBhIGlzZW7Dp8OjbyBk'
    'ZSBJUFRVLCBJbXBvc3RvIHByZWRpYWwgdGVycml0b3JpYWwgdXJiYW5vLCBhIGltw7N2ZWwgY2VkaWRvIGVtIGNvbW9kYXRvIGEg'
    'QWRtaW5pc3RyYcOnw6NvIHDDumJsaWNhIG11bmljaXBhbAlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzNzctMjAyMi5w'
    'ZGYNCjM3OAkwNy8xMS8yMglDcmlhw6fDo28gZGUgMiBDYXJnb3MgZGUgT2ZpY2lhaXMgQWRtaW5pc3RyYXRpdm9zIHBhcmEgbyBT'
    'ZXJ2acOnbyBkZSBBc3Npc3TDqm5jaWEgTcOpZGljYSBkZSBGcmFuY2lzY28gTW9yYXRvIOKAkyBTQU1FCVByZWZlaXR1cmEJLQlM'
    'ZWkgQ29tcGxlbWVudGFyIDM3OC0yMDIyLnBkZg0KMzc5CTE4LzExLzIyCUNyaWHDp8OjbyBkZSAxIENhcmdvIGRlIFBzaWPDs2xv'
    'Z28gcGFyYSBvIFNlcnZpw6dvIGRlIEFzc2lzdMOqbmNpYSBNw6lkaWNhIGRlIEZyYW5jaXNjbyBNb3JhdG8g4oCTIFNBTUUJUHJl'
    'ZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgMzc5LTIwMjIucGRmDQozODAJMTgvMTEvMjIJQ3JpYcOnw6NvIGRlIDMgQ2FyZ28g'
    'ZGUgT2ZpY2lhbCBhZG1pbmlzdHJhdGl2bywgNCBNw6lkaWNvcywgNCBUZXJhcGV1dGFzLCAyIEZhcm1hY8OqdXRpY29zIHBhcmEg'
    'byBTZXJ2acOnbyBkZSBBc3Npc3TDqm5jaWEgTcOpZGljYSBkZSBGcmFuY2lzY28gTW9yYXRvIOKAkyBTQU1FCVByZWZlaXR1cmEJ'
    'LQlMZWkgQ29tcGxlbWVudGFyIDM4MC5wZGYNCjM4MQkyMi8xMS8yMglEw6Egbm92YSBSZWRhw6fDo28gYW8gYXJ0aWdvIDEyIGRh'
    'IExlaSBDb21wbGVtZW50YXIgbsK6IDMyNi8yMDE4LCBkZSAyOCBkZSBBZ29zdG8gZGUgMjAxOAlQcmVmZWl0dXJhCS0JTGVpIENv'
    'bXBsZW1lbnRhciAzODEtMjAyMi5wZGYNCjM4MgkyMi8xMS8yMglEaXNww7VlIHNvYnJlIHVzb3MgZSDDrW5kaWNlcyB1cmJhbsOt'
    'c3RpY29zIG5vIHRlcnJpdMOzcmlvIGRlIEZyYW5jaXNjbyBNb3JhdG8gZSBkw6Egb3V0cmFzIHByb3ZpZMOqbmNpYXMJUHJlZmVp'
    'dHVyYQktCUxlaSBDb21wbGVtZW50YXIgMzgyLTIwMjIucGRmDQozODMJMjAvMDEvMjMJRXh0aW7Dp8OjbyBkZSBjYXJnb3MgZGUg'
    'cHJvdmltZW50byBlZmV0aXZvIGNvbnN0YW50ZXMgZG8gcXVhZHJvIGRlIHNlcnZpZG9yZXMgZG8gc2VydmnDp28gZGUgQXNzaXN0'
    'w6puY2lhIE3DqWRpY2EgZGUgRnJhbmNpc2NvIE1vcmF0byDigJMgU0FNRQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZXJtZW50YXIg'
    'MzgzLTIwMjMucGRmDQozODQJMTUvMDIvMjMJQ29uY2VkZSBSZWFqdXN0ZSBTYWxhcmlhbCBhb3MgU2Vydmlkb3JlcyBNdW5pY2lw'
    'YWlzCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM4NC0yMDIzLnBkZg0KMzg1CTE1LzAyLzIzCUFMVEVSQSBESVNQT1NJ'
    'VElWT1MgREEgTEVJIENPTVBMRU1FTlRBUiBOwrogMTQ0LCBERSAyOCBERSBERVpFTUJSTyBERSAyMDA1IOKAkyBSRUFKVVNURSBN'
    'QUdJU1TDiVJJTwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzODUtMjAyMy5wZGYNCjM4NgkxNS8wMi8yMwlJbmNvcnBv'
    'cmHDp8OjbyBEbyBQcsOqbWlvIERlIFZhbG9yaXphw6fDo28gQW8gUHJvZmlzc2lvbmFsIERhIEVkdWNhw6fDo28sIERlc3RpbmFk'
    'bywgRXhjbHVzaXZhbWVudGUsIEFvcyBQcm9maXNzaW9uYWlzIERvIFF1YWRybyBEZSBBcG9pbyBEYSBFZHVjYcOnw6NvCVByZWZl'
    'aXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM4Ni0yMDIzLnBkZg0KMzg3CTE1LzAyLzIzCUFkZXF1YcOnw6NvLCBuYSBmb3JtYSBk'
    'YSBjb25zdGl0dWnDp8OjbyBmZWRlcmFsLCBkYXMgcmVncmFzIGRlIGNvbmNlc3PDo28gZGUgYmVuZWbDrWNpb3MgZG8gcmVnaW1l'
    'IHByw7NwcmlvIGRlIHByZXZpZMOqbmNpYSBzb2NpYWwgZG8gbXVuaWPDrXBpbwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRh'
    'ciAzODctMjAyMy5wZGYNCjM4OAkxNS8wMy8yMwlEw6Egbm92YSByZWRhw6fDo28gYW8gYXJ0aWdvIDEzIGRhIExlaSBDb21wbGVt'
    'ZW50YXIgbsK6IDE0NCwgZGUgMjggZGUgZGV6ZW1icm8gZGUgMjAwNS4JUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgMzg4'
    'LTIwMjMucGRmDQozODkJMDIvMDgvMjMJQWx0ZXJhIExDIDM1Ny8yMDIyIOKAkyBGdW7Dp8O1ZXMgZ3JhdGlmaWNhZGFzIHByaXZh'
    'dGl2YXMgZGUgc2Vydmlkb3JlcyBww7pibGljb3MgZWZldGl2b3MgZGEgUHJlZmVpdHVyYSBNdW5pY2lwYWwgZGUgRnJhbmNpc2Nv'
    'IE1vcmF0bwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzODktMjAyMy5wZGYNCjM5MAkxNi8wOC8yMwlBbHRlcmEgTC5D'
    'LiAzNjAvMjAyMiDigJMgRXN0cnV0dXJhIFByZWZlaXR1cmEg4oCTIE5PVkEgU0VDUkVUQVJJQSDigJMgU0hBTUNFCVByZWZlaXR1'
    'cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM5MC0yMDIzLnBkZg0KMzkxCTE2LzA4LzIzCUNyaWHDp8OjbyBkZSBDYXJnb3MgRWZldGl2'
    'byBkbyBRdWFkcm8gZGUgTWFnaXN0w6lyaW8g4oCTIGRhIENsYXNzZSBkZSBEb2NlbnRlIOKAkyBJbmNpc28gSSBkbyBBcnQuIDTC'
    'uiBkYSBMZWkgQ29tcGxlbWVudGFyIDE0NC8yMDA1CVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM5MS0yMDIzLnBkZg0K'
    'MzkyCTE2LzA4LzIzCUNyaWHDp8OjbyBkZSBDYXJnb3MgZGUgQXR1YcOnw6NvIEV4Y2x1c2l2YSBuYSBTZWNyZXRhcmlhIGRlIEVk'
    'dWNhw6fDo28gZSBkw6Egb3V0cmFzIHByb3ZpZMOqbmNpYXMg4oCTIExJQlJBUwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRh'
    'ciAzOTItMjAyMy5wZGYNCjM5MwkxNi8wOC8yMwlDcmlhw6fDo28gZGUgQ2FyZ29zIGUgdmFnYXMgZGUgUHJvdmltZW50byBFZmV0'
    'aXZvIGUgZMOhIG91dHJhcyBQcm92aWTDqm5jaWFzCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM5My0yMDIzLnBkZg0K'
    'Mzk0CTMxLzA4LzIzCUFsdGVyYSBvIEFuZXhvIEkgZGEgTC5DLiAzNjEvMjAyMiBxdWUgZGlzcMO1ZSBzb2JyZSBhIGNyaWHDp8Oj'
    'byBkZSBjYXJnb3MgZGEgR3VhcmRhIENpdmlsIE11bmljaXBhbCBkYSBQcmVmZWl0dXJhCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxl'
    'bWVudGFyIDM5NC0yMDIzLnBkZg0KMzk1CTA2LzA5LzIzCUFsdGVyYSBvIEFuZXhvIEkgZGEgTC5DLiAzNTgvMjAyMiwgcXVlIGRp'
    'c3DDtWUgc29icmUgYXMgZnVuw6fDtWVzIGRlIGNvbmZpYW7Dp2EgcHJpdmF0aXZhcyBkZSBzZXJ2aWRvcmVzIGVmZXRpdm9zCVBy'
    'ZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM5NS0yMDIzLnBkZg0KMzk2CTA2LzA5LzIzCUFsdGVyYSBvcyBBbmV4b3MgSSwg'
    'SUlJIGUgSVYgZGEgTC5DLiAzNjEvMjAyMiBxdWUgZGlzcMO1ZSBzb2JyZSBhIGVzdHJ1dHVyYSBkb3MgY2FyZ29zIGRlIHByb3Zp'
    'bWVudG8gZW0gQ29taXNzw6NvCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDM5Ni0yMDIzLnBkZg0KMzk3CTA2LzA5LzIz'
    'CUFsdGVyYSBvcyBhbmV4b3MgSSBlIElJIGRhIEwuQy4gMzU3LzIwMjIgcXVlIGRpc3DDtWUgc29icmUgYXMgZnVuw6fDtWVzIGdy'
    'YXRpZmljYWRhcyBwcml2YXRpdmFzIGRlIHNlcnZpZG9yZXMgZWZldGl2b3MgZGEgUHJlZmVpdHVyYQlQcmVmZWl0dXJhCS0JTGVp'
    'IENvbXBsZW1lbnRhciAzOTctMjAyMy5wZGYNCjM5OAkwNi8wOS8yMwlDcmlhIGEgR3VhcmRhIENpdmlsIE11bmljaXBhbCBkZSBG'
    'cmFuY2lzY28gTW9yYXRvIOKAkyBSRVZPR0EgTC5DLiAzMTEvMjAxNglQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciAzOTgt'
    'MjAyMy5wZGYNCjM5OQkwNi8wOS8yMwlSZWd1bGFtZW50YSBhIGF0dWHDp8OjbyBkYSBHdWFyZGEgQ2l2aWwgTXVuaWNpcGFsIGRl'
    'IEZyYW5jaXNjbyBNb3JhdG8gKFJFR0lNRU5UTyBEQSBHVUFSREEgQ0lWSUwpCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFy'
    'IDM5OS0yMDIzLnBkZg0KNDAwCTA0LzEwLzIzCU5vcm1hcyBlIFByb2NlZGltZW50b3MgZXNwZWNpYWlzIHBhcmEgcmVndWxhcml6'
    'YcOnw6NvIGRlIGNvbnN0cnXDp8O1ZXMgaXJyZWd1bGFyZXMgb3UgY2xhbmRlc3RpbmFzIGluaWNpYWRhcyBhbnRlcmlvcm1lbnRl'
    'IMOgIEwuQy4gMzc2IEPDs2RpZ28gZGUgT2JyYXMJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgNDAwLTIwMjMucGRmDQo0'
    'MDEJMTkvMTAvMjMJQWx0ZXJhIERpc3Bvc2l0aXZvcyBkYSBMZWkgQ29tcGxlbWVudGFyIG7CuiAyNzcsIGRlIDA0IGRlIGFicmls'
    'IGRlIDIwMTIg4oCTIEFDUwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MDEtMjAyMy5wZGYNCjQwMgkwNi8xMC8yMwlB'
    'bHRlcmEgbyBBbmV4byBJSSBkYSBMLkMuIDM1NC8yMDIyIHF1ZSBkaXNww7VlIHNvYnJlIGEgRXN0cnV0dXJhIE9yZ2FuaXphY2lv'
    'bmFsIGRvIFNlcnZpw6dvIGRlIEFzc2lzdMOqbmNpYSBNw6lkaWNhIGRlIEZyYW5jaXNjbyBNb3JhdG8JUHJlZmVpdHVyYQktCUxl'
    'aSBDb21wbGVtZW50YXIgNDAyLTIwMjMucGRmDQo0MDMJMDYvMTAvMjMJQWNyZXNjZW50YSBEaXNwb3NpdGl2byBlIGFsdGVyYSBv'
    'cyBhbmV4b3MgZGEgTC5DLiAzNTYvMjAyMiBxdWUgZGlzcMO1ZSBzb2JyZSBhcyBGdW7Dp8O1ZXMgR3JhdGlmaWNhZGFzIFByaXZh'
    'dGl2YXMgZGUgc2Vydmlkb3JlcyBFZmV0aXZvcyBkbyBTQU1FCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQwMy0yMDIz'
    'LnBkZg0KNDA0CTA2LzEwLzIzCUNyaWHDp8OjbyBkZSBDYXJnb3MgZSBWYWdhcyBkZSBQcm92aW1lbnRvIEVmZXRpdm8gcGFyYSBv'
    'IFNlcnZpw6dvIGRlIEFzc2lzdMOqbmNpYSBNw6lkaWNhIGRlIEZyYW5jaXNjbyBNb3JhdG8g4oCTIFNBTUUJUHJlZmVpdHVyYQkt'
    'CUxlaSBDb21wZWxlbWVudGFyIDQwNC0yMDIzLnBkZg0KNDA1CTA2LzEwLzIzCUFsdGVyYSBvcyBpbmNpc29zIFhWIGUgWElYIGUg'
    'cmV2b2dhIG8gaW5jaXNvIFhYIGRvIGFydGlnbyAxMiwgZGEgTC5DLiAzOTgvMjAyMyBxdWUgQ3JpYSBhIEd1YXJkYSBDaXZpbCBN'
    'dW5pY2lwYWwJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgNDA1LTIwMjMucGRmDQo0MDYJMDYvMTAvMjMJQWx0ZXJhIGEg'
    'TC5DLiAzOTkvMjAyMywgcGFyYSBpbmNsdWlyIG5vIFJlZ3VsYW1lbnRvIG8gUHJvY2VkaW1lbnRvIEFkbWluaXN0cmF0aXZvIERp'
    'c2NpcGxpbmFyIGRhIEd1YXJkYSBDaXZpbCBNdW5pY2lwYWwJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgNDA2LTIwMjMu'
    'cGRmDQo0MDcJMjUvMDEvMjQJQ29uY2VkZSBSZWFqdXN0ZSBTYWxhcmlhbCBBb3MgU2Vydmlkb3JlcyBNdW5pY2lwYWlzIERhIEFk'
    'bWluaXN0cmHDp8OjbyBEaXJldGEsIERhIEF1dGFycXVpYSBTYW1lL0ZtIEUgRMOhIE91dHJhcyBQcm92aWTDqm5jaWFzCVByZWZl'
    'aXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQwNy0yMDI0LnBkZg0KNDA4CTI1LzAxLzI0CUNyaWHDp8OjbyBkZSB2YWdhcyBkZSBw'
    'cm92aW1lbnRvIGVmZXRpdm8gZSBkw6Egb3V0cmFzIHByb3ZpZMOqbmNpYXMuCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFy'
    'IDQwOC0yMDI0LnBkZg0KNDA5CTA5LzAyLzI0CUNvbmNlZGUgUmVhanVzdGUgU2FsYXJpYWwgYW9zIFNlcnZpZG9yZXMgZG8gUG9k'
    'ZXIgTGVnaXNsYXRpdm8gZSBkw6Egb3V0cmFzIHByb3ZpZMOqbmNpYXMJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgNDA5'
    'LTIwMjQucGRmDQo0MTAJMDkvMDIvMjQJRGlzY2lwbGluYSBvIFJlZ2ltZSBkZSBWZW5jaW1lbnRvcyBlIHZhbnRhZ2VucyBwZWN1'
    'bmnDoXJpYXMgZG9zIHNlcnZpZG9yZXMgcMO6YmxpY29zIGRvIFBvZGVyIExlZ2lzbGF0aXZvIGRvIE11bmljw61waW8gZGUgRnJh'
    'bmNpc2NvIE1vcmF0bwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MTAtMjAyNC5wZGYNCjQxMQkyNi8wMy8yNAlDcmlh'
    'w6fDo28gZGUgdmFnYXMgZGUgcHJvdmltZW50byBlZmV0aXZvIGUgZMOhIG91dHJhcyBwcm92aWTDqm5jaWFzLglQcmVmZWl0dXJh'
    'CS0JTGVpIENvbXBsZW1lbnRhciA0MTEtMjAyNC5wZGYNCjQxMgkyNi8wMy8yNAlEw6Egbm92YSByZWRhw6fDo28gYW8gQXJ0LiAx'
    'NzEgZGEgTGVpIENvbXBsZW1lbnRhciBuwrogNTEsIGRlIDI2IGRlIG5vdmVtYnJvIGRlIDE5OTcgZSBkw6Egb3V0cmFzIHByb3Zp'
    'ZMOqbmNpYXMJUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgNDEyLTIwMjQucGRmDQo0MTMJMjAvMDYvMjQJQ3JpYcOnw6Nv'
    'IGRlIDA3IHZhZ2FzIGRlIHJlY2VwY2lvbmlzdGEgcGFyYSBvIFNlcnZpw6dvIGRlIEFzc2lzdMOqbmNpYSBNw6lkaWNhIGRlIEZy'
    'YW5jaXNjbyBNb3JhdG8g4oCTIFNBTUUJUHJlZmVpdHVyYQktCUwuQy4gNDEzLTIwMjQucGRmDQo0MTQJMTIvMTEvMjQJQUxURVJB'
    'IEEgTEVJIENPTVBMRU1FTlRBUiBOwrogMzUzLCBERSAwOSBERSBGRVZFUkVJUk8gREUgMjAyMi4JUHJlZmVpdHVyYQktCUxlaSBD'
    'b21wbGVtZW50YXIgNDE0LSAyMDI0LnBkZg0KNDE1CTEyLzExLzI0CUNyaWHDp8OjbyBEbyBDb25zZWxobyBNdW5pY2lwYWwgRGUg'
    'UHJvdGXDp8OjbyBFIERlZmVzYSBDaXZpbCBFIERvIEZ1bmRvIE11bmljaXBhbCBEZSBQcm90ZcOnw6NvIEUgRGVmZXNhIENpdmls'
    'IERvIE11bmljw61waW8gRGUgRnJhbmNpc2NvIE1vcmF0bwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MTUtMjAyNC0u'
    'cGRmDQo0MTYJMTIvMTEvMjQJQUxURVJBIE9TIEFORVhPUyAgSUkgRSBJSUkgIERBIExFSSBDT01QTEVNRU5UQVIgTsK6IDM2MC8y'
    'MDIyIOKAkyBFU1RSVVRVUkEgUFJFRkVJVFVSQQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MTYtMjAyNC5wZGYNCjQx'
    'NwkxMi8xMS8yNAlBTFRFUkEgT1MgQU5FWE9TIEksIElJLCBJSUkgRSBJViBEQSBMRUkgQ09NUExFTUVOVEFSIE7CuiAzNjEvMjAy'
    'MiwgREUgMDIgREUgTUFSw4dPIERFIDIwMjIsICBDQVJHT1MgRU0gQ09NSVNTw4NPCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVu'
    'dGFyIDQxNy0yMDI0LnBkZg0KNDE4CTIyLzExLzI0CUTDgSBOT1ZBIFJFREHDh8ODTyBBTyBBUlRJR08gTsK6IDg2IERBIExFSSBD'
    'T01QTEVNRU5UQVIgTsKwIDUxLzE5OTcgUVVFIElOU1RJVFVJIE8gQ8OTRElHTyBUUklCVVTDgVJJTwlQcmVmZWl0dXJhCS0JTGVp'
    'IENvbXBsZW1lbnRhciA0MTgtMjAyNC5wZGYNCjQxOQkyNi8xMS8yNAlQTEFOTyBESVJFVE9SIAlQcmVmZWl0dXJhCS0JTC5DLiA0'
    'MTktMjAyNC5wZGYNCjQyMAkxOS8xMi8yNAlBbHRlcmEgTC5DLiA0MTkvMjAyNCDigJMgUGxhbm8gRGlyZXRvcglQcmVmZWl0dXJh'
    'CS0JTGVpIENvbXBsZW1lbnRhciA0MjAtMjAyNS5wZGYNCjQyMQkwNi8wMS8yMDI1CUVzdHJ1dHVyYSBkb3MgQ2FyZ29zIGRlIFBy'
    'b3ZpbWVudG8gZW0gQ29taXNzw6NvIGRvIFNlcnZpw6dvcyBkZSBBc3Npc3TDqm5jaWEgTcOpZGljYSBkZSBGcmFuY2lzY28gTW9y'
    'YXRvIOKAkyBTQU1FCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQyMS0yMDI1LnBkZg0KNDIyCTA2LzAxLzIwMjUJQWx0'
    'ZXJhIG9zIEFuZXhvcyBkYSBMLkMuIDM1NC8yMDIyIOKAkyBFc3RydXR1cmEgT3JnYW5pemFjaW9uYWwgZG8gU0FNRQlQcmVmZWl0'
    'dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MjItMjAyNS5wZGYNCjQyMwkwNi8wMi8yMDI1CUFjcmVzY2VudGEgZGlzcG9zaXRpdm8g'
    'w6AgTGVpIENvbXBsZW1lbnRhciBuwrogMzUzLzIwMjIg4oCTIHF1ZSBkaXNww7VlIHNvYnJlIGFzIGZ1bsOnw7Vlcy1hdGl2aWRh'
    'ZGVzIGRvIG1hZ2lzdMOpcmlvLCBwcml2YXRpdmFzIGEgc2Vydi4gcMO6YmxpY29zIGVmZXRpdm9z4oCmCVByZWZlaXR1cmEJLQlM'
    'ZWkgQ29tcGxlbWVudGFyIDQyMy0yMDI1LnBkZg0KNDI0CTA2LzAyLzIwMjUJQWx0ZXJhIGEgTGVpIENvbXBsZW1lbnRhciAzOTkv'
    'MjAyMywgcXVlIHJlZ3VsYW1lbnRhIGEgYXR1YcOnw6NvIGRhIEd1YXJkYSBDaXZpbCBNdW5pY2lwYWwgZGUgRnJhbmNpc2NvIE1v'
    'cmF0bwlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MjQtMjAyNS5wZGYNCjQyNQkwNi8wMi8yMDI1CUluc3RpdHVpIGEg'
    'RGnDoXJpYSBFc3BlY2lhbCBwb3IgSm9ybmFkYSBkZSBUcmFiYWxobyBkYSBHdWFyZGEgQ2l2aWwgTXVuaWNpcGFsIGRlIEZyYW5j'
    'aXNjbyBNb3JhdG8g4oCTIERFSkVUL0dDTQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MjUtMjAyNS5wZGYNCjQyNgkw'
    'Ni8wMi8yMDI1CUFsdGVyYSBvIGFuZXhvIElJSSBkYSBMZWkgQ29tcGxlbWVudGFyIDM2MS8yMDIyIOKAkyBxdWUgZGlzcMO1ZSBz'
    'b2JyZSBhIGVzdHJ1dHVyYSBkb3MgY2FyZ29zIGRlIFByb3ZpbWVudG8gZW0gQ29taXNzw6NvIGRhIFByZWZlaXR1cmEg4oCmCVBy'
    'ZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQyNi0yMDI1LnBkZg0KNDI3CTIwLzAyLzIwMjUJQ29uY2VkZSBSZWFqdXN0ZSBz'
    'YWxhcmlhbCBhb3Mgc2Vydmlkb3JlcyBNdW5pY2lwYWlzIGRhIEFkbWluaXN0cmHDp8OjbyBEaXJldGEgZSBkYSBBdXRhcnF1aWEg'
    'U2FtZS9GTQlQcmVmZWl0dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0MjctMjAyNS5wZGYNCjQyOAkyMC8wMi8yMDI1CUFsdGVyYSBE'
    'aXNwb3NpdGl2b3MgZGEgTGVpIGNvbXBsZW1lbnRhciAxNDQvMjAwNSDigJMgUmVhanVzdGUg4oCTIFBpc28gTWFnaXN0w6lyaW8J'
    'UHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50YXIgNDI4LTIwMjUucGRmDQo0MjkJMjYvMDIvMjAyNQlDb25jZWRlIFJlYWp1c3Rl'
    'IHNhbGFyaWFsIGFvcyBzZXJ2aWRvcmVzIE11bmljaXBhaXMgTEVHSVNMQVRJVk8JUHJlZmVpdHVyYQktCUxlaSBDb21wbGVtZW50'
    'YXIgNDI5LTIwMjUucGRmDQo0MzAJMDcvMDMvMjAyNQlBbHRlcmEgb3MgYW5leG9zIGRhIEwuQy4gMzU2LzIwMjIg4oCTIEZ1bsOn'
    'w7VlcyBHcmF0aWZpY2FkYXMgcHJpdmF0aXZhcyBkZSBTZXJ2aWRvcmVzIFDDumJsaWNvcyBFZmV0aXZvcyBkbyBTQU1FCVByZWZl'
    'aXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQzMC0yMDI1LnBkZg0KNDMxCTE5LzAzLzIwMjUJQWx0ZXJhIG8gQW5leG8gSSBkYSBM'
    'LkMuIDM2Mi8yMDIyIOKAkyBDcmlhw6fDo28gZGUgY2FyZ29zIGRhIEd1YXJkYSBDaXZpbCBNdW5pY2lwYWwgZGEgUHJlZmVpdHVy'
    'YSBkZSBGcmFuY2lzY28gTW9yYXRvCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQzMS0yMDI1LnBkZg0KNDMyCTAzLzA0'
    'LzIwMjUJQ3JpYcOnw6NvIGRlIFZhZ2FzIGUgQ2FyZ29zIGRlIFByb3ZpbWVudG8gRWZldGl2bwlQcmVmZWl0dXJhCS0JTC5DLiA0'
    'MzItMjAyNS5wZGYNCjQzMwkwMy8wNC8yMDI1CUFsdGVyYSBhIExlaSBjb21wbGVtZW50YXIgMzk4LzIwMjMg4oCTIHF1ZSBDcmlh'
    'IGEgR3VhcmRhIENpdmlsIG11bmljaXBhbCBkZSBGcmFuY2lzY28gTW9yYXRvIGUgZMOhIG91dHJhcyBwcm92aWTDqm5jaWFzCVBy'
    'ZWZlaXR1cmEJLQlMLkMuIDQzMy0yMDI1LnBkZg0KNDM0CTAzLzA0LzIwMjUJRMOhIE5vdmEgUmVkYcOnw6NvIGFvIEFydGlnbyA4'
    'wrogZGEgTGVpIENvbXBsZW1lbnRhciBuwrogMjc2LzIwMTIJUHJlZmVpdHVyYQktCUwuQy4gNDM0LTIwMjUucGRmDQo0MzUJMTcv'
    'MDQvMjAyNQlBbHRlcmEgTGVpIENvbXBsZW1lbnRhciAzNjAvMjAyMiDigJMgRXN0cnV0dXJhIEFkbWluaXN0cmF0aXZhIOKAkyBQ'
    'cmVmZWl0dXJhCVByZWZlaXR1cmEJLQlMLkMuIDQzNS0yMDI1LnBkZg0KNDM2CTE3LzA0LzIwMjUJQWx0ZXJhIExlaSBDb21wbGVt'
    'ZW50YXIgMzYxLzIwMjIg4oCTIEVzdHJ1dHVyYSBkb3MgY2FyZ29zIGRlIHByb3ZpbWVudG8gZW0gY29taXNzw6NvIGRhIFByZWZl'
    'aXR1cmEJUHJlZmVpdHVyYQktCUwuQy4gNDM2LTIwMjUucGRmDQo0MzcJMTcvMDQvMjAyNQlBbHRlcmEgTGVpIGNvbXBsZW1lbnRh'
    'ciAzNTgvMjAyMiDigJMgRnVuw6fDtWVzIGRlIGNvbmZpYW7Dp2EsIHByaXZhdGl2YXMgZGUgc2Vydmlkb3JlcyBww7pibGljb3Mg'
    'ZWZldGl2b3MgZGEgUHJlZmVpdHVyYQlQcmVmZWl0dXJhCS0JTC5DLiA0MzctMjAyNS5wZGYNCjQzOAkwOS8wNS8yMDI1CUFsdGVy'
    'YSBhIExlaSBjb21wbGVtZW50YXIgMzk4LzIwMjMg4oCTIHF1ZSBDcmlhIGEgR3VhcmRhIENpdmlsIG11bmljaXBhbCBkZSBGcmFu'
    'Y2lzY28gTW9yYXRvIGUgZMOhIG91dHJhcyBwcm92aWTDqm5jaWFzCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVudGFyIDQzOC0y'
    'MDI1LnBkZg0KNDM5CTA5LzA1LzIwMjUJQWx0ZXJhIGEgTGVpIENvbXBsZW1lbnRhciBuwrogNDI3LzIwMjUg4oCTIHF1ZSBjb25j'
    'ZWRlIHJlYWp1c3RlIHNhbGFyaWFsIGFvcyBzZXJ2aWRvcmVzIG11bmljaXBhaXMuCVByZWZlaXR1cmEJLQlMZWkgQ29tcGxlbWVu'
    'dGFyIDQzOS0yMDI1LnBkZg0KNDQwCTA5LzA1LzIwMjUJQ29uY2VkZSByZWFqdXN0ZSBhIHTDrXR1bG8gZGUgcmVjb21wb3Npw6fD'
    'o28gaW5mbGFjaW9uw6FyaWEgYW9zIGFnZW50ZXMgcG9sw610aWNvcyBlIGTDoSBvdXRyYXMgcHJvdmlkw6puY2lhcwlQcmVmZWl0'
    'dXJhCS0JTGVpIENvbXBsZW1lbnRhciA0NDAtMjAyNS5wZGYNCjQ0MQkyNC8wNi8yMDI1CUFsdGVyYSBMZWkgQ29tcGxlbWVudGFy'
    'IDM2MC8yMDIyIOKAkyBFc3RydXR1cmEgQWRtaW5pc3RyYXRpdmEg4oCTIFByZWZlaXR1cmEJUHJlZmVpdHVyYQkJTC5DLiA0NDEt'
    'MjAyNS5wZGYNCjQ0MgkxNS8wNy8yMDI1CVJlZ3VsYW1lbnRhIGEgRnVuw6fDo28tYXRpdmlkYWRlIGRvIE1hZ2lzdMOpcmlvLCBw'
    'cml2YXRpcmEgZGUgc2Vydmlkb3JlcyBww7pibGljb3MgZWZldGl2b3MgZG8gbWFnaXN0w6lyaW8gcMO6YmxpY28gbXVuaWNpcGFs'
    'CVByZWZlaXR1cmEJCUwuQy4gNDQyLTIwMjUucGRmDQo0NDMJMTUvMDcvMjAyNQlRdWFkcm8gZGUgQ2FyZ29zIEVmZXRpdm9zIGRv'
    'IG1hZ2lzdMOpcmlvIGRhIFByZWZlaXR1cmEgTXVuaWNpcGFsIGRlIEZyYW5jaXNjbyBNb3JhdG8JUHJlZmVpdHVyYQkJTC5DLiA0'
    'NDMtMjAyNS5wZGYNCjQ0NAkwOC8wOC8yMDI1CUFsdGVyYSBEaXNwb3NpdGl2b3MgZGEgTC5DLiA0MjUg4oCTIERpw6FyaWEgRXNw'
    'ZWNpYWwgcG9yIEpvcm5hZGEgRXh0cmFvcmRpbsOhcmlhIGRlIFRyYWJhbGhhIGRhIEdDTSBkZSBGcmFuY2lzY28gTW9yYXRvCVBy'
    'ZWZlaXR1cmEJCUwuQy4gNDQ0LTIwMjUucGRmDQo0NDUJMDgvMDgvMjAyNQlFeHRpbsOnw6NvIGRlIENhcmdvcyBQw7pibGljb3Mg'
    'ZGUgUHJvdmltZW50byBFZmV0aXZvCVByZWZlaXR1cmEJCUwuQy4gNDQ1LTIwMjUucGRmDQo0NDYJMjUvMDgvMjAyNQlBbHRlcmEg'
    'YSBMZWkgQ29tcGxlbWVudGFyIDM5OS8yMDIzIOKAkyBSZWd1bGFtZW50YSBhIEF0dWHDp8OjbyBkYSBHdWFyZGEgQ2l2aWwgTXVu'
    'aWNpcGFsIGRlIEZyYW5jaXNjbyBNb3JhdG8JUHJlZmVpdHVyYQkJTC5DLiA0NDYtMjAyNS5wZGYNCjQ0NwkyNS8wOC8yMDI1CUFs'
    'dGVyYSBhIExlaSBDb21wbGVtZW50YXIgMzYwLzIwMjIg4oCTIEVzdHJ1dHVyYSBPcmdhbml6YWNpb25hbCBkYSBQcmVmZWl0dXJh'
    'IGRlIEZyYW5jaXNjbyBNb3JhdG8JUHJlZmVpdHVyYQkJTC5DLiA0NDctMjAyNS5wZGYNCjQ0OAkyNS8wOC8yMDI1CUFsdGVyYSBv'
    'IEFuZXhvIEkgZGEgTGVpIENvbXBsZW1lbnRhciAzNTgvMjAyMiDigJMgRnXDp8O1ZXMgZGUgQ29uZmlhbsOnYSBQcml2YXRpdmFz'
    'IGRlIFNlcnZpZG9yZXMgUMO6YmxpY29zIEVmZXRpdm9zIGRhIFByZWZlaXR1cmEgZGUgRnJhbmNpc2NvIE1vcmF0bwlQcmVmZWl0'
    'dXJhCQlMLkMuIDQ0OC0yMDI1LnBkZg0KNDQ5CTI1LzA4LzIwMjUJQWx0ZXJhIG9zIEFuZXhvcyBJIGUgSUlJIGRhIExlaSBDb21w'
    'bGVtZW50YXIgMzYxLzIwMjIg4oCTIEVzdHJ1dHVyYSBkb3MgQ2FyZ29zIGRlIFByb3ZpbWVudG8gZW0gQ29taXNzw6NvIGRhIFBy'
    'ZWZlaXR1cmEgZGUgRnJhbmNpc2NvIE1vcmF0bwlQcmVmZWl0dXJhCQlMLkMuIDQ0OS0yMDI1LnBkZg0KNDUwCTAxLzEwLzIwMjUJ'
    'RMOhIE5vdmEgUmVkYcOnw6NvIGFvIEFydGlnbyAxODAgZGEgTGVpIENvbXBsZW1lbnRhciA1MS8xOTk3IOKAkyBDw7NkaWdvIFRy'
    'aWJ1dMOhcmlvCVByZWZlaXR1cmEJCQ0KNDUxCTAxLzEwLzIwMjUJQWx0ZXJhIGEgTGVpIENvbXBsZW1lbnRhciAzNTcvMjAyMiDi'
    'gJMgRnVuw6fDtWVzIEdyYXRpZmljYWRhcywgUHJpdmF0aXZhcyBkZSBTZXJ2aWRvcmVzIFDDumJsaWNvcyBFZmV0aXZvcyBkYSBQ'
    'cmVmZWl0dXJhCVByZWZlaXR1cmEJCQ0KNDUyCTA4LzEwLzIwMjUJQWx0ZXJhIG8gQW5leG8gSUlJIGRhIExlaSBDb21wbGVtZW50'
    'YXIgNDEwLzIwMjQg4oCTIExFR0lTTEFUSVZPCVByZWZlaXR1cmEJCQ0KNDUzCTE1LzEwLzIwMjUJQ29uY2Vzc8OjbyBkZSBBYm9u'
    'byBhbyBTZXJ2aWRvciBQw7pibGljbyBubyBkaWEgZG8gU2V1IEFuaXZlcnPDoXJpbyBlIEFsdGVyYSBhIExlaSBDb21wbGVtZW50'
    'YXIgMTQ0IOKAkyBMZWkgQ29tcGxlbWVudGFyIDM2MSBlIExlaSAxLjUyNy8xOTk0CVByZWZlaXR1cmEJCQ0KNDU0CTA2LzExLzIw'
    'MjUJQWx0ZXJhIG8gYW5leG8gSSBlIElJIGRhIExlaSBDb21wbGVtZW50YXIgNDQzLzIwMjUg4oCTIENhcmdvcyBlZmV0aXZvcyBk'
    'byBNYWdpc3TDqXJpbwlQcmVmZWl0dXJhCQkNCjQ1NQkwNi8xMS8yMDI1CUFsdGVyYSBvIGFydGlnbyA1NyBkYSBMZWkgQ29tcGxl'
    'bWVudGFyIDUxLSBDw7NkaWdvIFRyaWJ1dMOhcmlvIE11bmljaXBhbCDigJMgQ0FOQ0VMQURBIERJQSAxMy8xMS8yMDI1CVByZWZl'
    'aXR1cmEJCQ0KNDU2CTA2LzExLzIwMjUJQWx0ZXJhIGEgbGVpIGNvbXBsZW1lbnRhciA0MjEvMjAyNSDigJMgQ29uY2Vzc8OjbyBk'
    'ZSBhYm9ubyDigJMgU0FNRQlQcmVmZWl0dXJhCQkNCjQ1NwkyNS8xMS8yMDI1CUNyaWHDp8OjbyBkZSAwMyB2YWdhcyBkZSBFbmZl'
    'cm1laXJvIOKAkyBQU0YgZSAwNCB2YWdhcyBkZSBUw6ljbmljbyBkZSBFbmZlcm1hZ2VtIHBhcmEgbyBTZXJ2acOnbyBkZSBBc3Np'
    'c3QuIC5Nw6lkaWNhIOKAkyBTQU1FL0ZNCVByZWZlaXR1cmEJCQ=='
)

COLUNAS_DADOS = [
    'exercicio_lei',
    'lei_numero',
    'data_elaboracao',
    'orgao_elaboracao',
    'link_lei',
    'complemento_informacoes',
    'processo_sei',
    'assunto_lei',
]

CAMPOS_BUSCA = (
    'exercicio_lei',
    'lei_numero',
    'data_elaboracao',
    'assunto_lei',
    'orgao_elaboracao',
    'processo_sei',
    'link_lei',
)


def texto_limpo(valor):
    """Converte valores vazios/nulos em texto e remove espaços externos."""
    if valor is None:
        return ''
    try:
        if pd.isna(valor):
            return ''
    except (TypeError, ValueError):
        pass
    return str(valor).strip()


def normalizar_ano(valor):
    """Evita apresentar anos numéricos como 2026.0."""
    ano = texto_limpo(valor)
    if re.fullmatch(r'\d{4}\.0+', ano):
        return ano.split('.', 1)[0]
    return ano


def normalizar_numero(valor):
    """Remove o sufixo decimal .0 de números inteiros vindos da planilha/banco."""
    numero = texto_limpo(valor)
    if re.fullmatch(r'\d+\.0+', numero):
        return numero.split('.', 1)[0]
    return numero


def chave_numerica_lei(valor):
    """Retorna uma chave que ordena leis_complementares numericamente, não como texto.

    Exemplos: 1, 2, 10, 100, 108 (e não 1, 10, 100, 108, 2).
    Caso exista algum sufixo textual, ele é usado apenas como desempate.
    """
    numero = normalizar_numero(valor)
    correspondencia = re.match(r"^(\d+)(.*)$", numero)
    if correspondencia:
        parte_numerica, sufixo = correspondencia.groups()
        return (0, int(parte_numerica), sufixo.casefold())
    return (1, 0, numero.casefold())


def chave_ordenacao_lei(registro):
    """Ordena por exercício e, dentro dele, pelo número numérico da lei."""
    ano = normalizar_ano(registro.get('exercicio_lei', ''))
    try:
        ano_numerico = int(ano)
    except (TypeError, ValueError):
        ano_numerico = 999999
    return (ano_numerico, chave_numerica_lei(registro.get('lei_numero', '')))


def formatar_data(valor):
    data = texto_limpo(valor)
    if not data:
        return ''
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', data):
        convertida = pd.to_datetime(data, format='%Y-%m-%d', errors='coerce')
    else:
        convertida = pd.to_datetime(data, dayfirst=True, errors='coerce')
    if pd.isna(convertida):
        return data
    return convertida.strftime('%d/%m/%Y')


def normalizar_registros(registros):
    """Normaliza campos sem sobrescrever o número de lei já fornecido."""
    normalizados = []
    for registro in registros:
        linha = dict(registro)
        nomes_colunas = {normalizar_cabecalho(chave): chave for chave in linha}
        sinonimos = {
            'exercicio_lei': ('exercicio lei', 'exercicio', 'ano'),
            'lei_numero': ('lei numero', 'lei ordinaria', 'lei l', 'lei', 'numero da lei', 'numero da lei'),
            'data_elaboracao': ('data elaboracao', 'data'),
            'orgao_elaboracao': ('orgao elaboracao', 'elaboracao', 'orgao'),
            'processo_sei': ('processo sei', 'sei'),
            'link_lei': ('link da lei', 'link lei', 'link'),
            'complemento_informacoes': ('complemento informacoes', 'complemento'),
            'assunto_lei': ('assunto lei', 'assunto'),
            'source_key': ('source key', 'chave origem', 'chave original'),
        }
        for campo, alternativas in sinonimos.items():
            if texto_limpo(linha.get(campo, '')):
                continue
            for alternativa in alternativas:
                chave = nomes_colunas.get(alternativa)
                if chave is not None and texto_limpo(linha.get(chave, '')):
                    linha[campo] = linha[chave]
                    break
            if not texto_limpo(linha.get(campo, '')) and campo == 'complemento_informacoes':
                for nome_normalizado, chave in nomes_colunas.items():
                    if nome_normalizado.startswith('complemento ') and texto_limpo(linha.get(chave, '')):
                        linha[campo] = linha[chave]
                        break

        ano_original = texto_limpo(linha.get('exercicio_lei', ''))
        numero_original = texto_limpo(linha.get('lei_numero', ''))

        # Compatibilidade com planilhas antigas que juntavam ano e número
        # na primeira coluna (por exemplo, 2026105). 2026.0 não é dividido.
        if not numero_original and re.fullmatch(r'\d{5,}', ano_original):
            ano_original, numero_original = ano_original[:4], ano_original[4:]

        linha['exercicio_lei'] = normalizar_ano(ano_original)
        linha['lei_numero'] = normalizar_numero(numero_original)
        linha['data_elaboracao'] = formatar_data(linha.get('data_elaboracao', ''))
        linha['assunto_lei'] = texto_limpo(linha.get('assunto_lei', ''))
        linha['source_key'] = texto_limpo(linha.get('source_key', ''))
        if not linha['assunto_lei']:
            complemento = texto_limpo(linha.get('complemento_informacoes', ''))
            if complemento.startswith('ASSUNTO: '):
                linha['assunto_lei'] = complemento.removeprefix('ASSUNTO: ').strip()

        for campo in COLUNAS_DADOS:
            linha.setdefault(campo, '')
            if campo not in ('exercicio_lei', 'lei_numero', 'data_elaboracao'):
                linha[campo] = texto_limpo(linha.get(campo, ''))

        linha['_search_text'] = ' '.join(
            texto_limpo(linha.get(campo, '')) for campo in CAMPOS_BUSCA
        ).casefold()
        # Chave única da interface, independente de ano/número repetidos.
        linha['_row_key'] = uuid.uuid4().hex
        normalizados.append(linha)
    return normalizados


def normalizar_cabecalho(valor):
    sem_acento = unicodedata.normalize('NFKD', str(valor))
    sem_acento = ''.join(c for c in sem_acento if not unicodedata.combining(c))
    return re.sub(r'[^a-z0-9]+', ' ', sem_acento.lower()).strip()


def carregar_planilha():
    """Carrega a base oficial de Leis Complementares incorporada no arquivo."""
    tsv_texto = base64.b64decode(EMBEDDED_TSV_B64).decode('utf-8-sig')
    df = pd.read_csv(io.StringIO(tsv_texto), sep='\t', dtype=str, keep_default_na=False)
    registros = []
    for _, linha in df.iterrows():
        numero = texto_limpo(linha.get('Lei Complementar', ''))
        data = texto_limpo(linha.get('Data', ''))
        arquivo = texto_limpo(linha.get('Digitalizados', ''))
        # O ano normalmente está no nome do PDF; para registros sem PDF,
        # usa-se o ano da data de promulgação.
        anos = re.findall(r'(?:19|20)\d{2}', arquivo)
        if anos:
            ano = anos[-1]
        else:
            ano_data = re.search(r'(?:^|/)\d{2,4}$', data)
            if ano_data:
                parte = ano_data.group(0).lstrip('/')
                ano = ('20' + parte) if len(parte) == 2 else parte
            else:
                ano = ''
        registros.append({
            'exercicio_lei': ano,
            'lei_numero': numero,
            'data_elaboracao': data,
            'assunto_lei': texto_limpo(linha.get('Assunto', '')),
            'orgao_elaboracao': texto_limpo(linha.get('Promulgação', '')),
            'processo_sei': texto_limpo(linha.get('Obs:', '')),
            'link_lei': arquivo,
            'complemento_informacoes': '',
        })
    registros = normalizar_registros(registros)
    return [r for r in registros if r['exercicio_lei'] and r['lei_numero']]

def _conectar_postgresql():
    "Abre a conexão direta com o PostgreSQL informado pelo Render."
    return psycopg2.connect(RAW_DATABASE_URL)


def _garantir_esquema_banco(conexao):
    "Cria/atualiza a tabela sem apagar registros existentes."
    campos = (
        'exercicio_lei', 'lei_numero', 'data_elaboracao',
        'orgao_elaboracao', 'processo_sei', 'assunto_lei',
        'complemento_informacoes', 'link_lei', 'source_key',
    )
    with conexao.cursor() as cursor:
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS leis_complementares (
                id BIGSERIAL PRIMARY KEY,
                exercicio_lei TEXT,
                lei_numero TEXT,
                data_elaboracao TEXT,
                assunto_lei TEXT,
                orgao_elaboracao TEXT,
                processo_sei TEXT,
                complemento_informacoes TEXT,
                link_lei TEXT,
                source_key TEXT
            )
        ''')
        cursor.execute('''
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'leis_complementares'
        ''')
        existentes = {linha[0] for linha in cursor.fetchall()}
        tipos = {
            'exercicio_lei': 'TEXT', 'lei_numero': 'TEXT',
            'data_elaboracao': 'TEXT', 'orgao_elaboracao': 'TEXT',
            'processo_sei': 'TEXT', 'assunto_lei': 'TEXT',
            'complemento_informacoes': 'TEXT', 'link_lei': 'TEXT',
            'source_key': 'TEXT',
        }
        for campo in campos:
            if campo not in existentes:
                cursor.execute(f'ALTER TABLE leis_complementares ADD COLUMN {campo} {tipos[campo]}')
            else:
                cursor.execute(f'ALTER TABLE leis_complementares ALTER COLUMN {campo} TYPE TEXT')
        cursor.execute('''
            DELETE FROM leis_complementares a USING leis_complementares b
            WHERE a.ctid < b.ctid
              AND a.exercicio_lei IS NOT NULL
              AND a.lei_numero IS NOT NULL
              AND a.exercicio_lei = b.exercicio_lei
              AND a.lei_numero = b.lei_numero
        ''')
        cursor.execute('''
            CREATE UNIQUE INDEX IF NOT EXISTS uq_leis_ano_numero
            ON leis_complementares (exercicio_lei, lei_numero)
        ''')
    return campos


def carregar_banco():
    if not DATABASE_URL:
        return []
    conexao = None
    try:
        conexao = _conectar_postgresql()
        _garantir_esquema_banco(conexao)
        conexao.commit()
        with conexao.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute('SELECT * FROM leis_complementares ORDER BY exercicio_lei, lei_numero')
            linhas = cursor.fetchall()
        return normalizar_registros([dict(linha) for linha in linhas])
    except Exception as e:
        print(f'Erro ao ler do PostgreSQL: {e}')
        if conexao:
            conexao.rollback()
        return []
    finally:
        if conexao:
            conexao.close()


def _valores_banco(registro, source_key=None):
    ano = normalizar_ano(registro.get('exercicio_lei', ''))
    numero = normalizar_numero(registro.get('lei_numero', ''))
    data = pd.to_datetime(registro.get('data_elaboracao', ''), dayfirst=True, errors='coerce')
    return {
        'exercicio_lei': ano or None,
        'lei_numero': numero or None,
        'data_elaboracao': None if pd.isna(data) else data.strftime('%Y-%m-%d'),
        'orgao_elaboracao': texto_limpo(registro.get('orgao_elaboracao', '')) or None,
        'processo_sei': texto_limpo(registro.get('processo_sei', '')) or None,
        'assunto_lei': texto_limpo(registro.get('assunto_lei', '')) or None,
        'complemento_informacoes': texto_limpo(registro.get('complemento_informacoes', '')) or None,
        'link_lei': texto_limpo(registro.get('link_lei', '')) or None,
        'source_key': texto_limpo(source_key or registro.get('source_key', '')) or f'{ano}|{numero}',
    }


def _upsert_lei(cursor, valores):
    campos = tuple(valores)
    colunas = ', '.join(campos)
    marcadores = ', '.join(['%s'] * len(campos))
    atualizaveis = ', '.join(
        f'{campo} = EXCLUDED.{campo}'
        for campo in campos if campo not in ('exercicio_lei', 'lei_numero')
    )
    cursor.execute(f'''
        INSERT INTO leis_complementares ({colunas}) VALUES ({marcadores})
        ON CONFLICT (exercicio_lei, lei_numero)
        DO UPDATE SET {atualizaveis}
    ''', tuple(valores[campo] for campo in campos))


def salvar_no_banco(registro, source_key=None):
    '''Insere ou atualiza uma lei pela chave estável ano+número.'''
    if not DATABASE_URL:
        return
    conexao = _conectar_postgresql()
    try:
        _garantir_esquema_banco(conexao)
        with conexao.cursor() as cursor:
            _upsert_lei(cursor, _valores_banco(registro, source_key))
        conexao.commit()
    finally:
        conexao.close()


def migrar_planilha_para_banco():
    '''Migra todos os registros do TSV para o PostgreSQL de forma idempotente.'''
    if not DATABASE_URL:
        raise RuntimeError('DATABASE_URL não configurada para a migração PostgreSQL.')
    conexao = None
    try:
        registros = carregar_planilha()
        conexao = _conectar_postgresql()
        _garantir_esquema_banco(conexao)
        inseridos = atualizados = erros = 0
        with conexao.cursor() as cursor:
            for registro in registros:
                try:
                    valores = _valores_banco(registro)
                    cursor.execute('''
                        SELECT 1 FROM leis_complementares
                        WHERE exercicio_lei = %s AND lei_numero = %s
                        LIMIT 1
                    ''', (valores['exercicio_lei'], valores['lei_numero']))
                    existente = cursor.fetchone()
                    _upsert_lei(cursor, valores)
                    if existente:
                        atualizados += 1
                    else:
                        inseridos += 1
                except Exception as err:
                    erros += 1
                    print(f"Erro ao migrar {registro.get('exercicio_lei')}|{registro.get('lei_numero')}: {err}")
        conexao.commit()
        resultado = {'lidos': len(registros), 'inseridos': inseridos, 'atualizados': atualizados, 'erros': erros}
        print('Migração PostgreSQL concluída: '
              f"{len(registros)} lidos, {inseridos} inseridos, {atualizados} atualizados, {erros} erros.")
        return resultado
    except Exception as err:
        if conexao:
            conexao.rollback()
        print(f'Erro geral na migração PostgreSQL: {err}')
        return {'lidos': 0, 'inseridos': 0, 'atualizados': 0, 'erros': 1}
    finally:
        if conexao:
            conexao.close()


def aplicar_assuntos_e_links(registros):
    """Mantém assunto e link fornecidos pela base oficial de Leis Complementares."""
    for registro in registros:
        registro['_search_text'] = ' '.join(
            texto_limpo(registro.get(campo, '')) for campo in CAMPOS_BUSCA
        ).casefold()
    return registros


def carregar_dados():
    # A planilha oficial contém Ano e Lei Complementar em colunas distintas.
    # Ela é usada como referência quando o banco tem números vazios.
    try:
        dados_planilha = carregar_planilha()
    except Exception as e:
        print(f'Erro ao carregar do Drive: {e}')
        dados_planilha = []

    dados_banco = carregar_banco()
    if not dados_planilha:
        return aplicar_assuntos_e_links(dados_banco)
    if not dados_banco:
        return aplicar_assuntos_e_links(dados_planilha)

    por_ano_numero = {
        (linha['exercicio_lei'], linha['lei_numero']): i
        for i, linha in enumerate(dados_planilha)
        if linha['exercicio_lei'] and linha['lei_numero']
    }
    por_ano_data = {}
    for i, linha in enumerate(dados_planilha):
        chave = (linha['exercicio_lei'], linha['data_elaboracao'])
        if all(chave):
            por_ano_data.setdefault(chave, []).append(i)

    chaves_removidas = set()
    for registro in dados_banco:
        ano = registro['exercicio_lei']
        numero = registro['lei_numero']
        chave_atual = (ano, numero)
        source_key = texto_limpo(registro.get('source_key', ''))
        chave_original = None
        if '|' in source_key:
            ano_original, numero_original = source_key.rsplit('|', 1)
            chave_original = (
                normalizar_ano(ano_original),
                normalizar_numero(numero_original),
            )

        indice = por_ano_numero.get(chave_atual) if ano and numero else None
        if chave_original and chave_original != chave_atual:
            indice_antigo = por_ano_numero.get(chave_original)
            if indice_antigo is not None:
                chaves_removidas.add(dados_planilha[indice_antigo]['_row_key'])
        elif chave_original and chave_original == chave_atual:
            indice = por_ano_numero.get(chave_original, indice)

        if indice is None and not source_key and ano and registro['data_elaboracao']:
            candidatos = por_ano_data.get((ano, registro['data_elaboracao']), [])
            for campo in ('orgao_elaboracao', 'link_lei', 'processo_sei'):
                valor = registro.get(campo, '')
                if valor:
                    filtrados = [i for i in candidatos if dados_planilha[i].get(campo) == valor]
                    if filtrados:
                        candidatos = filtrados
            if len(candidatos) == 1:
                indice = candidatos[0]

        if indice is not None:
            destino = dados_planilha[indice]
            if source_key:
                for campo in (*COLUNAS_DADOS, 'assunto_lei'):
                    destino[campo] = registro.get(campo, '')
                destino['exercicio_lei'] = ano
                destino['lei_numero'] = numero
                destino['source_key'] = source_key
            else:
                for campo in COLUNAS_DADOS:
                    # O ano e o número da planilha são a referência canônica.
                    if campo in ('exercicio_lei', 'lei_numero'):
                        continue
                    if registro.get(campo):
                        destino[campo] = registro[campo]
        elif ano and numero:
            # Mantém leis complementares cadastradas no banco que ainda não estão na planilha.
            registro['_row_key'] = uuid.uuid4().hex
            dados_planilha.append(registro)
            por_ano_numero[chave_atual] = len(dados_planilha) - 1

    if chaves_removidas:
        dados_planilha = [linha for linha in dados_planilha if linha['_row_key'] not in chaves_removidas]
    return aplicar_assuntos_e_links(dados_planilha)


@ui.page('/')
def main_page():
    ui.colors(primary='#1e3a8a')
    dados = carregar_dados()

    with ui.header().classes('bg-blue-900 text-white p-4 flex justify-between items-center shadow-md'):
        ui.label('Prefeitura de Francisco Morato — Leis').classes('text-xl font-bold')
        ui.button(
            '➕ Adicionar Lei Complementar Complementar',
            on_click=lambda: abrir_novo_lei_complementar(),
        ).classes('bg-green-600 hover:bg-green-700 text-white font-bold')

    with ui.column().classes('w-full p-6 max-w-7xl mx-auto'):
        ui.label('Consulta Pública de Leis Complementares Municipais').classes(
            'text-2xl font-bold text-gray-800 mb-1'
        )
        ui.label(
            'Pesquise por nome, rua, lote, número da lei complementar, órgão ou processo SEI.'
        ).classes('text-gray-600 mb-6')
        ui.label('Dê dois cliques em uma lei para abrir a edição.').classes('text-sm text-gray-500 mb-3')

        anos_disponiveis = sorted(
            {
                normalizar_ano(d.get('exercicio_lei', ''))
                for d in dados
                if normalizar_ano(d.get('exercicio_lei', ''))
            },
            reverse=True,
        )
        opcoes_ano = ['Todos os Anos'] + anos_disponiveis
        estado_lista = {'pagina': 1, 'filtrados': [], 'texto_busca': ''}

        def executar_busca(evento=None):
            estado_lista['texto_busca'] = texto_limpo(search_input.value).casefold()
            aplicar_filtros()

        with ui.row().classes('w-full gap-4 mb-4 items-center'):
            search_input = ui.input(
                placeholder='🔍 Digite para pesquisar em toda a tabela...'
            ).classes('flex-1 shadow-sm')
            ui.button('Buscar', on_click=executar_busca).classes(
                'bg-blue-700 hover:bg-blue-800 text-white font-bold'
            )
            select_ano = ui.select(
                options=opcoes_ano,
                value='Todos os Anos',
                label='Filtrar por Ano',
            ).classes('w-48 shadow-sm')

        colunas = [
            {
                'name': 'exercicio_lei',
                'label': 'Ano',
                'field': 'exercicio_lei',
                'sortable': True,
                'align': 'center',
                'style': 'min-width: 85px;',
                'headerStyle': 'min-width: 85px;',
            },
            {
                'name': 'lei_numero',
                'label': 'Lei Complementar',
                'field': 'lei_numero',
                'sortable': True,
                'align': 'center',
                'style': 'min-width: 115px;',
                'headerStyle': 'min-width: 115px;',
            },
            {
                'name': 'data_elaboracao',
                'label': 'Data',
                'field': 'data_elaboracao',
                'sortable': True,
                'align': 'center',
                'style': 'min-width: 115px;',
                'headerStyle': 'min-width: 115px;',
            },
            {
                'name': 'assunto_lei',
                'label': 'Assunto do Lei',
                'field': 'assunto_lei',
                'align': 'left',
                'style': 'min-width: 320px; max-width: 520px; white-space: normal; overflow-wrap: anywhere;',
                'headerStyle': 'min-width: 320px;',
            },
            {
                'name': 'orgao_elaboracao',
                'label': 'Elaboração',
                'field': 'orgao_elaboracao',
                'align': 'left',
                'style': 'min-width: 190px; white-space: normal;',
                'headerStyle': 'min-width: 190px;',
            },
            {
                'name': 'processo_sei',
                'label': 'Processo SEI',
                'field': 'processo_sei',
                'align': 'left',
                'style': 'min-width: 190px; white-space: normal;',
                'headerStyle': 'min-width: 190px;',
            },
            {
                'name': 'link_lei',
                'label': 'Link do Lei',
                'field': 'link_lei',
                'align': 'center',
                'style': 'min-width: 115px; width: 120px;',
                'headerStyle': 'min-width: 115px; width: 120px;',
            },
        ]

        tabela = ui.table(
            columns=colunas,
            rows=[],
            row_key='_row_key',
            pagination=50,
        ).classes('w-full shadow-lg rounded-lg border').props(
            'table-style="width: 100%; table-layout: auto;" hide-bottom'
        )

        tabela.add_slot('body-cell-link_lei', """
            <q-td :props="props" style="min-width: 115px; text-align: center;">
                <a v-if="props.value && String(props.value).startsWith('http')"
                   :href="props.value" target="_blank" rel="noopener noreferrer"
                   class="inline-block rounded bg-blue-700 px-3 py-1 font-medium text-white hover:bg-blue-800">
                    Abrir ↗
                </a>
                <span v-else class="text-gray-400">-</span>
            </q-td>
        """)

        tamanho_pagina = 50

        def aplicar_filtros(reset_pagina=True):
            texto_busca = estado_lista['texto_busca']
            ano_sel = select_ano.value or 'Todos os Anos'
            if reset_pagina:
                estado_lista['pagina'] = 1

            filtrados = []
            for linha in dados:
                if ano_sel != 'Todos os Anos' and normalizar_ano(
                    linha.get('exercicio_lei', '')
                ) != ano_sel:
                    continue
                texto_linha = linha.get('_search_text') or ''
                if texto_busca and texto_busca not in texto_linha:
                    continue
                filtrados.append(linha)

            # O número vem como texto do banco/planilha; a ordenação precisa
            # ser numérica para manter 1, 2, 3 ... 100, 108.
            filtrados.sort(key=chave_ordenacao_lei)
            estado_lista['filtrados'] = filtrados
            total = len(filtrados)
            total_paginas = max(1, (total + tamanho_pagina - 1) // tamanho_pagina)
            estado_lista['pagina'] = min(estado_lista['pagina'], total_paginas)
            inicio = (estado_lista['pagina'] - 1) * tamanho_pagina
            fim = min(inicio + tamanho_pagina, total)
            tabela.rows = filtrados[inicio:fim]
            tabela.update()

            if total:
                texto_pagina = (
                    f'Mostrando {inicio + 1}–{fim} de {total} leis_complementares '
                    f'(página {estado_lista["pagina"]} de {total_paginas})'
                )
            else:
                texto_pagina = 'Nenhuma lei encontrado.'
            informacao_pagina.set_text(texto_pagina)

        def pagina_anterior():
            if estado_lista['pagina'] > 1:
                estado_lista['pagina'] -= 1
                aplicar_filtros(reset_pagina=False)

        def proxima_pagina():
            total_paginas = max(
                1,
                (len(estado_lista['filtrados']) + tamanho_pagina - 1) // tamanho_pagina,
            )
            if estado_lista['pagina'] < total_paginas:
                estado_lista['pagina'] += 1
                aplicar_filtros(reset_pagina=False)

        with ui.row().classes('w-full justify-between items-center mt-3'):
            ui.button('← Anterior', on_click=pagina_anterior).props('outline')
            informacao_pagina = ui.label('Carreganda leis complementares...').classes('text-sm text-gray-600')
            ui.button('Próxima →', on_click=proxima_pagina).props('outline')

        search_input.on('keydown.enter', executar_busca)
        select_ano.on('update:model-value', aplicar_filtros)
        aplicar_filtros()

        estado_edicao = {'row_key': None, 'source_key': None}

        with ui.dialog() as modal_cadastro, ui.card().classes('w-full max-w-lg p-6'):
            ui.label('Cadastrar ou editar lei').classes('text-xl font-bold mb-4 text-blue-900')

            in_exercicio = ui.input('Ano (Exercício)', placeholder='Ex: 2026').classes('w-full')
            in_numero = ui.input('Número do Lei "G"', placeholder='Ex: 105').classes('w-full')
            in_data = ui.input('Data (DD/MM/AAAA)', placeholder='Ex: 14/10/2026').classes('w-full')
            in_orgao = ui.input(
                'Órgão de Elaboração',
                placeholder='Ex: Coordenadoria de Assuntos de Secretaria',
            ).classes('w-full')
            in_sei = ui.input(
                'Processo SEI',
                placeholder='Ex: 3516309.433.00006204/2026-15',
            ).classes('w-full')
            in_assunto = ui.input(
                'Assunto do Lei',
                placeholder='Digite o assunto; este campo será apenas texto',
            ).classes('w-full')
            in_link = ui.input(
                'Link direto do Lei (Google Drive)',
                placeholder='Cole o link compartilhável do PDF',
            ).classes('w-full')

            def definir_valor(campo, valor):
                campo.value = texto_limpo(valor)
                campo.update()

            def abrir_novo_lei_complementar():
                estado_edicao['row_key'] = None
                estado_edicao['source_key'] = None
                for campo in (in_exercicio, in_numero, in_data, in_orgao, in_sei, in_assunto, in_link):
                    definir_valor(campo, '')
                modal_cadastro.open()

            def extrair_linha(objeto):
                if isinstance(objeto, dict):
                    if objeto.get('_row_key'):
                        return objeto
                    for valor in objeto.values():
                        linha = extrair_linha(valor)
                        if linha is not None:
                            return linha
                elif isinstance(objeto, (list, tuple)):
                    for valor in objeto:
                        linha = extrair_linha(valor)
                        if linha is not None:
                            return linha
                return None

            def abrir_edicao(evento):
                linha = extrair_linha(getattr(evento, 'args', evento))
                if linha is None:
                    ui.notify('Não consegui identificar a linha. Tente dar duplo clique novamente.', type='warning')
                    return
                estado_edicao['row_key'] = linha.get('_row_key')
                estado_edicao['source_key'] = linha.get('source_key') or (
                    f"{linha.get('exercicio_lei', '')}|{linha.get('lei_numero', '')}"
                )
                definir_valor(in_exercicio, linha.get('exercicio_lei', ''))
                definir_valor(in_numero, linha.get('lei_numero', ''))
                definir_valor(in_data, linha.get('data_elaboracao', ''))
                definir_valor(in_orgao, linha.get('orgao_elaboracao', ''))
                definir_valor(in_sei, linha.get('processo_sei', ''))
                definir_valor(in_assunto, linha.get('assunto_lei', ''))
                definir_valor(in_link, linha.get('link_lei', ''))
                modal_cadastro.open()

            def salvar_lei():
                ano = normalizar_ano(in_exercicio.value)
                numero = normalizar_numero(in_numero.value)
                if not ano or not numero:
                    ui.notify('Preencha o ano e o número da lei complementar.', type='warning')
                    return

                chave_linha = estado_edicao['row_key']
                for existente in dados:
                    if existente.get('_row_key') == chave_linha:
                        continue
                    if (existente.get('exercicio_lei'), existente.get('lei_numero')) == (ano, numero):
                        ui.notify('Já existe uma lei com esse ano e número.', type='warning')
                        return

                assunto = texto_limpo(in_assunto.value)
                source_key = estado_edicao['source_key'] or f'{ano}|{numero}'
                novo_registro = {
                    'exercicio_lei': ano,
                    'lei_numero': numero,
                    'data_elaboracao': formatar_data(in_data.value),
                    'orgao_elaboracao': texto_limpo(in_orgao.value),
                    'processo_sei': texto_limpo(in_sei.value),
                    'assunto_lei': assunto,
                    'complemento_informacoes': f'ASSUNTO: {assunto}' if assunto else '',
                    'link_lei': texto_limpo(in_link.value),
                    'source_key': source_key,
                    '_row_key': chave_linha or uuid.uuid4().hex,
                }
                novo_registro['_search_text'] = ' '.join(
                    texto_limpo(novo_registro.get(campo, '')) for campo in CAMPOS_BUSCA
                ).casefold()

                if DATABASE_URL:
                    try:
                        salvar_no_banco(novo_registro, source_key)
                    except Exception as err:
                        ui.notify(f'Erro ao salvar no banco: {err}', type='negative')
                        return

                indice_existente = next(
                    (i for i, linha in enumerate(dados) if linha.get('_row_key') == chave_linha),
                    None,
                ) if chave_linha else None
                if indice_existente is None:
                    dados.insert(0, novo_registro)
                else:
                    dados[indice_existente] = novo_registro

                if ano not in opcoes_ano:
                    opcoes_ano.append(ano)
                    opcoes_ano[1:] = sorted(opcoes_ano[1:], reverse=True)
                    select_ano.options = opcoes_ano
                    select_ano.update()
                aplicar_filtros()
                modal_cadastro.close()
                estado_edicao['row_key'] = None
                estado_edicao['source_key'] = None
                ui.notify('Lei salvo/atualizado com sucesso.', type='positive')

            with ui.row().classes('w-full justify-end gap-2 mt-4'):
                ui.button('Cancelar', on_click=modal_cadastro.close).classes('bg-gray-400 text-white')
                ui.button('Salvar / Atualizar Lei Complementar', on_click=salvar_lei).classes(
                    'bg-blue-900 text-white font-bold'
                )

        tabela.on('rowDblclick', abrir_edicao)


if __name__ in {'__main__', '__mp_main__'}:
    # No Render, a base oficial é sincronizada antes de a primeira página ser servida.
    if not DATABASE_URL:
        raise RuntimeError(
            'DATABASE_URL não configurada. Defina a variável DATABASE_URL no Render '
            'para conectar ao PostgreSQL e migrar as leis complementares L.'
        )
    migrar_planilha_para_banco()
    ui.run(host='0.0.0.0', port=PORT, reload=False)
